<?php

namespace QueueWorker;

use Workerman\Worker;
use Workerman\Timer;

/**
 * Core worker logic for the Workerman event loop.
 *
 * Encapsulates all state and callbacks that were previously closures/globals
 * in bin/worker.php. Each Workerman child process gets its own instance.
 */
class Worker_Process
{
    private const QW_CRON_SITE_LOCK_TTL_SECONDS = 360;
    private const QW_CRON_SITE_LOCK_REFRESH_SECONDS = 60;

    /** @var string Absolute path to wp-load.php */
    private string $wp_load;

    /** @var string Primary site domain for WordPress bootstrap */
    private string $primary_domain;

    /** @var string Absolute path to execute-job.php */
    private string $execute_script;

    /** @var string Absolute path to scan-cron.php */
    private string $scan_script;

    // --- Configuration ---
    private int $max_concurrent;
    private int $max_batch_size;
    private int $cron_max_concurrent;
    private int $cron_max_batch_size;
    private array $cron_lanes;
    private int $as_max_concurrent;
    private int $as_max_batch_size;
    private array $as_lanes;
    private array $urgent_hooks;
    private array $low_priority_hooks;
    private int $as_rescan_interval;
    private int $batch_timeout;
    private int $rescan_interval;
    private int $scheduling_horizon;
    private int $scan_timeout;
    private int $memory_limit;
    private int $uptime_limit;

    // --- Per-process state ---
    /** @var array<string, int> tracking_key => timer_id */
    private array $pending_timers = [];

    /** @var array<string, Job_Payload> tracking_key => payload */
    private array $pending_timer_payloads = [];

    /** @var list<array{process: resource, pipes: array, payloads: list<Job_Payload>, started: int, stdout: string, stderr: string, lane: string, cron_site_lock_owner: string, cron_site_lock_refreshed: int}> */
    private array $running_processes = [];

    /** @var array<string, array<int, list<Job_Payload>>> lane => site_id => [payload, ...] */
    private array $pending_batch = [];

    /** @var array<string, array<int, list<Job_Payload>>> lane => site_id => [payload, ...] */
    private array $pending_as_batch = [];

    private int $running_jobs = 0;
    private int $schedule_jitter = 0;
    private int $coalesce_window = 0;
    /** @var list<string> */
    private array $coalesce_exempt_hooks = [];
    private int $start_time;
    private bool $is_rescanning = false;
    /** @var array{process: resource, pipes: array, started: int, stdout: string, stderr: string}|null */
    private ?array $active_scan_process = null;
    private int $last_rescan_started = 0;
    private int $last_rescan_finished = 0;
    private int $last_rescan_duration = 0;
    private bool $is_ready = false;
    private string $failure_reason = '';
    private bool $is_draining = false;
    private bool $recycle_requested = false;
    private string $drain_reason = '';
    private int $worker_id = 0;
    /** @var array<int, true> */
    private array $unroutable_sites_logged = [];

    public function __construct(string $wp_load, string $primary_domain, string $execute_script, string $scan_script = '')
    {
        $this->wp_load        = $wp_load;
        $this->primary_domain = $primary_domain;
        $this->execute_script = $execute_script;
        $this->scan_script    = $scan_script;

        $this->max_concurrent  = Config::max_concurrent();
        $this->max_batch_size  = Config::max_batch_size();
        $this->cron_max_concurrent = Config::cron_max_concurrent();
        $this->cron_max_batch_size = Config::cron_max_batch_size();
        $this->cron_lanes      = Config::cron_lanes();
        $this->as_max_concurrent = Config::action_scheduler_max_concurrent();
        $this->as_max_batch_size = Config::action_scheduler_max_batch_size();
        $this->as_lanes       = Config::action_scheduler_lanes();
        $this->urgent_hooks   = Config::urgent_hooks();
        $this->low_priority_hooks = Config::low_priority_hooks();
        $this->as_rescan_interval = Config::action_scheduler_rescan_interval();
        $this->batch_timeout   = Config::batch_timeout();
        $this->rescan_interval = Config::rescan_interval();
        $this->scheduling_horizon = Config::scheduling_horizon();
        $this->schedule_jitter = Config::schedule_jitter();
        $this->coalesce_window = Config::coalesce_window();
        $this->coalesce_exempt_hooks = Config::coalesce_exempt_hooks();
        $this->scan_timeout    = Config::scan_timeout();
        $this->memory_limit    = Config::memory_limit();
        $this->uptime_limit    = Config::uptime_limit();
        $this->start_time      = time();
    }

    /**
     * Workerman onWorkerStart callback.
     */
    public function on_worker_start(Worker $w): void
    {
        $this->start_time = time();
        $worker_id = $w->id;
        $this->worker_id = $worker_id;
        $socket_path = Config::socket_path();

        if ($worker_id === 0 && file_exists($socket_path)) {
            chmod($socket_path, 0660);
        }

        try {
            $this->bootstrap_wordpress();
        } catch (\Throwable $e) {
            $this->mark_unready($worker_id, 'startup', $e);
            return;
        }

        Worker::log(sprintf('[W%d] WordPress bootstrapped for scanning. Primary domain: %s', $worker_id, $this->primary_domain));

        self::ensure_lock_table();

        if ($worker_id === 0) {
            Job_Log::ensure_table();
        }

        // Batch flush timer — every 1 second. Action Scheduler gets its own
        // lane so due AS jobs are not starved behind noisy WP-Cron batches.
        Timer::add(1, fn() => $this->flush_batches());

        // Subprocess polling timer — every 0.5 seconds. Full-network scans use
        // the same non-blocking poll cycle so they cannot stall this event loop.
        Timer::add(0.5, fn() => $this->poll_processes($worker_id));

        // Initial DB scan. Only one coordinator worker performs the expensive
        // full-network scan so large multisite networks do not block every
        // event loop child at startup.
        if ($this->is_rescan_coordinator($worker_id)) {
            Worker::log(sprintf('[W%d] Scanning database for pending jobs...', $worker_id));
            $this->run_full_rescan($worker_id);
            Worker::log(sprintf('[W%d] Full-network scan started in a subprocess.', $worker_id));
        } else {
            Worker::log(sprintf('[W%d] Skipping full-network scan; worker 0 is rescan coordinator.', $worker_id));
        }

        // Periodic full-network rescan. Keep it on the coordinator worker only
        // so status commands and urgent Action Scheduler notifications can be
        // handled by other children while WP-Cron backlogs are being scanned.
        Timer::add($this->rescan_interval, function () use ($worker_id) {
            if (!$this->is_rescan_coordinator($worker_id)) {
                return;
            }
            Worker::log(sprintf('[W%d][RESCAN] %d timers pending, rescanning...', $worker_id, count($this->pending_timers)));
            $this->run_full_rescan($worker_id);
        });

        // Action Scheduler can miss instant socket notification when an action
        // is enqueued before its integration hook is registered in a request.
        // Keep a short AS-only safety scan in the current/root context; the
        // full multisite rescan still covers per-site and sovereign tables.
        Timer::add($this->as_rescan_interval, function () use ($worker_id) {
            Worker::log(sprintf('[W%d][AS_RESCAN] scanning pending Action Scheduler jobs...', $worker_id));
            $this->rescan_action_scheduler_jobs();
        });

        $stagger = $worker_id * 5;
        if ($stagger > 0) {
            Timer::add($stagger, function () {}, null, false);
        }

        $this->maintain_cli_opcache();
        Timer::add(3600, fn() => $this->maintain_cli_opcache());

        // Memory and uptime watchdog
        Timer::add(30, function () use ($worker_id) {
            $this->notify_supervisor();
            $this->check_limits($worker_id);
        });
        $this->is_ready = true;
        $this->notify_supervisor();
    }

    /**
     * Workerman onMessage callback.
     */
    public function on_message($connection, string $data): void
    {
        $data = trim($data);

        $decoded = json_decode($data, true);
        if (is_array($decoded) && isset($decoded['command'])) {
            $this->handle_command($connection, $decoded);
            return;
        }

        if ($this->is_draining) {
            $connection->close(json_encode(['accepted' => false, 'reason' => 'worker_draining']) . "\n");
            return;
        }

        if (!$this->is_ready) {
            Worker::log('[SOCKET] Dropping job because the worker is unavailable: ' . $this->failure_reason);
            $connection->close(json_encode([
                'accepted' => false,
                'reason'   => 'worker_unavailable',
            ]) . "\n");
            return;
        }

        try {
            $payload = Job_Payload::from_json($data);
            $this->schedule_timer($payload);
            $connection->close(json_encode(['accepted' => true]) . "\n");
        } catch (\Throwable $e) {
            Worker::log('[SOCKET] Invalid payload: ' . $e->getMessage());
            $connection->close(json_encode([
                'accepted' => false,
                'reason'   => 'invalid_payload',
            ]) . "\n");
        }
    }

    /**
     * Workerman onWorkerStop callback.
     */
    public function on_worker_stop(): void
    {
        // Workerman's graceful SIGQUIT/SIGUSR2 waits for this callback. The
        // host must use KillMode=mixed so job subprocesses do not also receive
        // the signal, and allow at least the configured batch timeout to stop.
        // Mark exit requested first to avoid recursive stopAll() while polling.
        $this->recycle_requested = true;
        $this->begin_draining('supervisor stop/reload');
        $last_heartbeat = 0;
        while ($this->running_processes !== [] || $this->active_scan_process !== null) {
            $this->poll_processes($this->worker_id);
            if (time() - $last_heartbeat >= 15) {
                $this->notify_supervisor();
                $last_heartbeat = time();
            }
            usleep(100000);
        }
    }

    private function notify_supervisor(): void
    {
        // The scan coordinator must remain responsive. Other pool children
        // must not hide a wedged coordinator by sending their own heartbeat.
        if ($this->worker_id === 0 && $this->is_ready && !Systemd_Notifier::heartbeat()) {
            Worker::log('[WATCHDOG] Could not notify systemd coordinator liveness');
        }
    }

    // ------------------------------------------------------------------
    // Private methods
    // ------------------------------------------------------------------

    private function bootstrap_wordpress(): void
    {
        $_SERVER['HTTP_HOST']      = $this->primary_domain;
        $_SERVER['SERVER_NAME']    = $this->primary_domain;
        $_SERVER['REQUEST_URI']    = '/';
        $_SERVER['SERVER_PORT']    = '443';
        $_SERVER['HTTPS']          = 'on';
        $_SERVER['REQUEST_METHOD'] = 'GET';

        require_once $this->wp_load;
    }

    /**
     * Leaves the worker available for status requests while preventing a failed
     * startup from repeatedly crashing and respawning it.
     */
    private function mark_unready(int $worker_id, string $context, \Throwable $e): void
    {
        $this->is_ready = false;
        $this->failure_reason = sprintf('%s failed: %s: %s', $context, get_class($e), $e->getMessage());

        Worker::log(sprintf(
            '[W%d][UNAVAILABLE] %s. Jobs are paused; resolve the error and restart the worker.',
            $worker_id,
            $this->failure_reason
        ));
    }

    /**
     * Schedule a one-shot timer for a job payload.
     */
    private function schedule_timer(Job_Payload $payload): void
    {
        if ($this->is_draining) {
            return;
        }
        if ($payload->site_url === '') {
            if (!isset($this->unroutable_sites_logged[$payload->site_id])) {
                Worker::log(sprintf(
                    '[SKIP][UNROUTABLE] Site %d has no uniquely owned bootstrap domain; jobs remain pending until routing metadata is repaired.',
                    $payload->site_id
                ));
                $this->unroutable_sites_logged[$payload->site_id] = true;
            }
            return;
        }

        if ($payload->timestamp > time() + $this->scheduling_horizon) {
            return;
        }

        $key = $payload->tracking_key();
        if (isset($this->pending_timers[$key])) {
            return;
        }
        // Workerman timers must use a positive interval. Due or overdue
        // payloads still need to run immediately, so schedule them on the next
        // event-loop tick instead of passing 0 to Timer::add().
        $due = $this->coalesced_timestamp_for($payload);
        $delay = max(0.001, $due - time());
        if ($due === $payload->timestamp) {
            $delay += $this->jitter_for($payload);
        }
        $timer_id = Timer::add($delay, fn($p) => $this->execute_job($p), [$payload], false);
        $this->pending_timers[$key] = $timer_id;
        $this->pending_timer_payloads[$key] = $payload;
    }

    /**
     * Slot-aligned start time for eligible recurring low-priority payloads.
     *
     * Rounds the due time up to the next boundary of a per-site grid so that
     * jobs of one site in the same slot start together and share a process.
     * Returns the original timestamp when coalescing is off or excluded; never
     * returns an earlier time. Takes precedence over jitter.
     */
    private function coalesced_timestamp_for(Job_Payload $payload): int
    {
        $timestamp = (int) $payload->timestamp;
        $window = $this->coalesce_window;
        if ($window <= 0
            || $payload->source === 'action_scheduler'
            || !$payload->is_recurring()
            || $timestamp <= time()
            || $this->payload_priority_rank($payload) < 35
            || $this->hook_matches($payload->hook, $this->coalesce_exempt_hooks)
        ) {
            return $timestamp;
        }

        $offset = crc32((string) $payload->site_id) % $window;

        return (int) (ceil(($timestamp - $offset) / $window) * $window + $offset);
    }

    /**
     * Stable extra delay (seconds) for recurring maintenance payloads; 0 when off or excluded.
     */
    private function jitter_for(Job_Payload $payload): int
    {
        if ($this->schedule_jitter <= 0
            || $payload->source === 'action_scheduler'
            || !$payload->is_recurring()
            || $payload->timestamp <= time()
            || $this->payload_priority_rank($payload) < 35
        ) {
            return 0;
        }

        $cap = min($this->schedule_jitter, intdiv((int) $payload->interval, 2));
        if ($cap <= 0) {
            return 0;
        }

        return crc32($payload->site_id . ':' . $payload->hook) % ($cap + 1);
    }

    /**
     * Fired by timer when a job is due. Claims the job and adds to pending batch.
     */
    private function execute_job(Job_Payload $payload): void
    {
        $key = $payload->tracking_key();
        unset($this->pending_timers[$key]);
        unset($this->pending_timer_payloads[$key]);

        if ($this->is_draining) {
            return;
        }

        if ($payload->source === 'action_scheduler') {
            $this->execute_action_scheduler_job($payload);
            return;
        }

        $lane = $this->cron_lane_for($payload);
        if ($this->running_process_count($lane) >= $this->cron_lane_max_concurrent($lane)) {
            // Re-schedule with 2s delay
            $timer_id = Timer::add(2, fn($p) => $this->execute_job($p), [$payload], false);
            $this->pending_timers[$key] = $timer_id;
            $this->pending_timer_payloads[$key] = $payload;
            return;
        }

        // Atomically claim — only one worker process wins
        $lock_key = 'qw_' . substr(md5($key), 0, 40);
        if (!$this->claim_job($lock_key)) {
            return;
        }

        // Collect into pending batch — flushed by the batch timer
        $payload->lane = $lane;
        $this->pending_batch[$lane][$payload->site_id][] = $payload;
    }

    /**
     * Fired by timer when an Action Scheduler job is due.
     *
     * Action Scheduler gets a dedicated lane instead of sharing the normal
     * WP-Cron concurrency budget. This preserves exact scheduling for urgent
     * AS work (checkout pending-site publish, domain stages, billing jobs)
     * even when the worker is draining many recurring cron events.
     */
    private function execute_action_scheduler_job(Job_Payload $payload): void
    {
        if ($this->is_draining) {
            return;
        }
        $key = $payload->tracking_key();

        $lane = $this->action_scheduler_lane_for($payload);
        if ($this->running_process_count($lane) >= $this->lane_max_concurrent($lane)) {
            $timer_id = Timer::add(1, fn($p) => $this->execute_action_scheduler_job($p), [$payload], false);
            $this->pending_timers[$key] = $timer_id;
            $this->pending_timer_payloads[$key] = $payload;
            return;
        }

        $lock_key = 'qw_' . substr(md5($key), 0, 40);
        if (!$this->claim_job($lock_key)) {
            return;
        }

        $this->pending_as_batch[$lane][$payload->site_id][] = $payload;
    }

    /**
     * Spawn a subprocess to execute a batch of jobs (all same site).
     */
    private function spawn_batch(
        array $payloads,
        int $worker_id,
        string $lane = 'wp_cron',
        string $cron_site_lock_owner = ''
    ): bool
    {
        $json_array = array_map(
            fn($p) => array_merge(json_decode($p->to_json(), true), ['lane' => $lane]),
            $payloads
        );
        $json_data = json_encode($json_array);
        // No shell wrapper: termination/reaping must address the actual PHP
        // executor, not leave its child running after a shell is killed.
        $process = proc_open([PHP_BINARY, ...Config::cli_opcache_args(), $this->execute_script, '--stdin'], [
            0 => ['pipe', 'r'],
            1 => ['pipe', 'w'],
            2 => ['pipe', 'w'],
        ], $pipes);

        if (!is_resource($process)) {
            Worker::log(sprintf(
                '[W%d][ERROR] Failed to spawn subprocess for batch of %d jobs on site %d',
                $worker_id,
                count($payloads),
                $payloads[0]->site_id
            ));
            if ($cron_site_lock_owner !== '') {
                $this->release_cron_site_lock($payloads[0]->site_id, $cron_site_lock_owner);
            }
            return false;
        }

        // Write JSON payload to stdin, then close
        fwrite($pipes[0], $json_data);
        fclose($pipes[0]);
        stream_set_blocking($pipes[1], false);
        stream_set_blocking($pipes[2], false);

        $this->running_jobs++;
        $this->running_processes[] = [
            'process'                  => $process,
            'pipes'                    => $pipes,
            'payloads'                 => $payloads,
            'started'                  => time(),
            'stdout'                   => '',
            'stderr'                   => '',
            'lane'                     => $lane,
            'cron_site_lock_owner'     => $cron_site_lock_owner,
            'cron_site_lock_refreshed' => time(),
        ];

        $hooks = array_map(fn($p) => $p->hook, $payloads);
        $priority_summary = $this->batch_priority_summary($payloads);
        Worker::log(sprintf(
            '[W%d][SPAWN][%s] Batch: %d jobs on site %d (pid %d, %d running, priority: %s): %s',
            $worker_id,
            $lane,
            count($payloads),
            $payloads[0]->site_id,
            proc_get_status($process)['pid'] ?? 0,
            $this->running_jobs,
            $priority_summary,
            implode(', ', array_unique($hooks))
        ));

        return true;
    }

    /**
     * Flush pending batches — takes up to max_batch_size per site.
     */
    private function flush_batches(): void
    {
        if ($this->is_draining) {
            return;
        }
        $this->flush_action_scheduler_batches();

        foreach ($this->ordered_cron_lanes() as $lane) {
            foreach ($this->ordered_site_ids_by_priority($this->pending_batch[$lane]) as $site_id) {
                $payloads = $this->pending_batch[$lane][$site_id] ?? [];
                if (empty($payloads)) {
                    unset($this->pending_batch[$lane][$site_id]);
                    continue;
                }
                if ($this->running_process_count($lane) >= $this->cron_lane_max_concurrent($lane)) {
                    break;
                }
                $site_lock_owner = $this->claim_cron_site_lock((int) $site_id);
                if ($site_lock_owner === null) {
                    continue;
                }
                $this->sort_payloads_by_priority($this->pending_batch[$lane][$site_id]);
                $batch = array_splice($this->pending_batch[$lane][$site_id], 0, $this->cron_lane_max_batch_size($lane));
                // Worker ID isn't critical for batch flush logging; use 0
                if (!$this->spawn_batch($batch, 0, $lane, $site_lock_owner)) {
                    array_splice($this->pending_batch[$lane][$site_id], 0, 0, $batch);
                    continue;
                }
                if (empty($this->pending_batch[$lane][$site_id])) {
                    unset($this->pending_batch[$lane][$site_id]);
                }
            }

            if (empty($this->pending_batch[$lane])) {
                unset($this->pending_batch[$lane]);
            }
        }
    }

    private function ordered_cron_lanes(): array
    {
        $ordered = [];
        foreach ($this->cron_lanes as $lane) {
            $name = $lane['name'] ?? '';
            if ($name !== '' && isset($this->pending_batch[$name])) {
                $ordered[] = $name;
            }
        }

        if (isset($this->pending_batch['wp_cron'])) {
            $ordered[] = 'wp_cron';
        }

        foreach (array_keys($this->pending_batch) as $lane) {
            if (!in_array($lane, $ordered, true)) {
                $ordered[] = $lane;
            }
        }

        return $ordered;
    }

    private function cron_lane_for(Job_Payload $payload): string
    {
        foreach ($this->cron_lanes as $lane) {
            if (!$this->lane_matches($lane, $payload)) {
                continue;
            }

            return $lane['name'];
        }

        return 'wp_cron';
    }

    /**
     * Flush pending Action Scheduler batches before normal WP-Cron batches.
     */
    private function flush_action_scheduler_batches(): void
    {
        foreach ($this->ordered_action_scheduler_lanes() as $lane) {
            if (empty($this->pending_as_batch[$lane])) {
                continue;
            }

            foreach ($this->ordered_site_ids_by_priority($this->pending_as_batch[$lane]) as $site_id) {
                $payloads = $this->pending_as_batch[$lane][$site_id] ?? [];
                if (empty($payloads)) {
                    unset($this->pending_as_batch[$lane][$site_id]);
                    continue;
                }
                if ($this->running_process_count($lane) >= $this->lane_max_concurrent($lane)) {
                    break;
                }
                $this->sort_payloads_by_priority($this->pending_as_batch[$lane][$site_id]);
                $batch = array_splice($this->pending_as_batch[$lane][$site_id], 0, $this->lane_max_batch_size($lane));
                if (!$this->spawn_batch($batch, 0, $lane)) {
                    array_splice($this->pending_as_batch[$lane][$site_id], 0, 0, $batch);
                    continue;
                }
                if (empty($this->pending_as_batch[$lane][$site_id])) {
                    unset($this->pending_as_batch[$lane][$site_id]);
                }
            }

            if (empty($this->pending_as_batch[$lane])) {
                unset($this->pending_as_batch[$lane]);
            }
        }
    }

    private function ordered_action_scheduler_lanes(): array
    {
        $ordered = [];
        foreach ($this->as_lanes as $lane) {
            $name = $lane['name'] ?? '';
            if ($name !== '' && isset($this->pending_as_batch[$name])) {
                $ordered[] = $name;
            }
        }

        foreach (array_keys($this->pending_as_batch) as $lane) {
            if (!in_array($lane, $ordered, true)) {
                $ordered[] = $lane;
            }
        }

        return $ordered;
    }

    private function ordered_site_ids_by_priority(array $site_batches): array
    {
        $site_ids = array_keys($site_batches);
        usort($site_ids, function (int $left, int $right) use ($site_batches): int {
            $left_payload = $this->highest_priority_payload($site_batches[$left] ?? []);
            $right_payload = $this->highest_priority_payload($site_batches[$right] ?? []);

            if ($left_payload === null || $right_payload === null) {
                return ($left_payload === null) <=> ($right_payload === null);
            }

            $rank = $this->payload_priority_rank($left_payload) <=> $this->payload_priority_rank($right_payload);
            if ($rank !== 0) {
                return $rank;
            }

            $timestamp = $left_payload->timestamp <=> $right_payload->timestamp;
            if ($timestamp !== 0) {
                return $timestamp;
            }

            return $left <=> $right;
        });

        return $site_ids;
    }

    private function highest_priority_payload(array $payloads): ?Job_Payload
    {
        if (empty($payloads)) {
            return null;
        }

        $this->sort_payloads_by_priority($payloads);

        return $payloads[0];
    }

    private function sort_payloads_by_priority(array &$payloads): void
    {
        uasort($payloads, function (Job_Payload $left, Job_Payload $right): int {
            $rank = $this->payload_priority_rank($left) <=> $this->payload_priority_rank($right);
            if ($rank !== 0) {
                return $rank;
            }

            $timestamp = $left->timestamp <=> $right->timestamp;
            if ($timestamp !== 0) {
                return $timestamp;
            }

            return strcmp($left->tracking_key(), $right->tracking_key());
        });

        $payloads = array_values($payloads);
    }

    private function payload_priority_rank(Job_Payload $payload): int
    {
        if ($this->hook_matches($payload->hook, $this->urgent_hooks)) {
            return 10;
        }

        if ($this->hook_matches($payload->hook, $this->low_priority_hooks) || $this->is_maintenance_hook($payload->hook)) {
            return 40;
        }

        if ($payload->is_one_shot()) {
            return 20;
        }

        if ($payload->is_recurring() && $this->is_business_recurring_hook($payload->hook)) {
            return 30;
        }

        return $payload->is_recurring() ? 35 : 25;
    }

    private function hook_matches(string $hook, array $patterns): bool
    {
        foreach ($patterns as $pattern) {
            if ($hook === $pattern || fnmatch($pattern, $hook)) {
                return true;
            }
        }

        return false;
    }

    private function is_business_recurring_hook(string $hook): bool
    {
        return (bool) preg_match('/(import|domain|payment|billing|checkout)/i', $hook);
    }

    private function is_maintenance_hook(string $hook): bool
    {
        return (bool) preg_match('/(cleanup|clean|gc|cache|update|statistics|stats|newsletter)/i', $hook);
    }

    private function batch_priority_summary(array $payloads): string
    {
        $parts = [];
        foreach ($payloads as $payload) {
            $parts[] = sprintf('%s=%d/%s', $payload->hook, $this->payload_priority_rank($payload), $payload->source_metadata());
        }

        return implode(', ', array_slice($parts, 0, 5)) . (count($parts) > 5 ? ', ...' : '');
    }

    private function action_scheduler_lane_for(Job_Payload $payload): string
    {
        foreach ($this->as_lanes as $lane) {
            if (!$this->lane_matches($lane, $payload)) {
                continue;
            }

            return $lane['name'];
        }

        return 'action_scheduler';
    }

    private function lane_matches(array $lane, Job_Payload $payload): bool
    {
        if (!empty($lane['sites']) && !in_array($payload->site_id, $lane['sites'], true)) {
            return false;
        }
        if (!empty($lane['groups']) && !in_array($payload->group, $lane['groups'], true)) {
            return false;
        }
        if (!empty($lane['hooks']) && !in_array($payload->hook, $lane['hooks'], true)) {
            return false;
        }

        return true;
    }

    private function lane_max_concurrent(string $lane_name): int
    {
        foreach ($this->as_lanes as $lane) {
            if ($lane['name'] === $lane_name) {
                return (int) $lane['max_concurrent'];
            }
        }

        return $this->as_max_concurrent;
    }

    private function lane_max_batch_size(string $lane_name): int
    {
        foreach ($this->as_lanes as $lane) {
            if ($lane['name'] === $lane_name) {
                return (int) $lane['max_batch_size'];
            }
        }

        return $this->as_max_batch_size;
    }

    private function cron_lane_max_concurrent(string $lane_name): int
    {
        foreach ($this->cron_lanes as $lane) {
            if ($lane['name'] === $lane_name) {
                return (int) $lane['max_concurrent'];
            }
        }

        return $this->cron_max_concurrent;
    }

    private function cron_lane_max_batch_size(string $lane_name): int
    {
        foreach ($this->cron_lanes as $lane) {
            if ($lane['name'] === $lane_name) {
                return (int) $lane['max_batch_size'];
            }
        }

        return $this->cron_max_batch_size;
    }

    private function running_process_count(string $lane): int
    {
        $count = 0;
        foreach ($this->running_processes as $proc) {
            if (($proc['lane'] ?? 'wp_cron') === $lane) {
                $count++;
            }
        }
        return $count;
    }

    /**
     * Poll running subprocesses for completion or timeout.
     */
    private function poll_processes(int $worker_id): void
    {
        $this->poll_full_rescan($worker_id);

        foreach ($this->running_processes as $i => $proc) {
            $cron_site_lock_owner = $proc['cron_site_lock_owner'];
            $lock_refreshed = $proc['cron_site_lock_refreshed'];
            if ($cron_site_lock_owner !== '' && time() - $lock_refreshed >= self::QW_CRON_SITE_LOCK_REFRESH_SECONDS) {
                if ($this->refresh_cron_site_lock($proc['payloads'][0]->site_id, $cron_site_lock_owner)) {
                    $this->running_processes[$i]['cron_site_lock_refreshed'] = time();
                } else {
                    $this->terminate_and_reap_process($proc);
                    Worker::log(sprintf(
                        '[W%d][LOCK][LOST] Batch: %d jobs on site %d lost its cron site lease',
                        $worker_id,
                        count($proc['payloads']),
                        $proc['payloads'][0]->site_id
                    ));
                    $this->release_running_cron_site_lock($proc);
                    unset($this->running_processes[$i]);
                    $this->running_jobs--;
                    continue;
                }
            }

            // Read available output
            $out = stream_get_contents($proc['pipes'][1]);
            if ($out !== false && $out !== '') {
                $this->running_processes[$i]['stdout'] .= $out;
            }
            $err = stream_get_contents($proc['pipes'][2]);
            if ($err !== false && $err !== '') {
                $this->running_processes[$i]['stderr'] .= $err;
            }

            $status = proc_get_status($proc['process']);

            if (!$status['running']) {
                // Read remaining output
                $remaining = stream_get_contents($proc['pipes'][1]);
                if ($remaining) {
                    $this->running_processes[$i]['stdout'] .= $remaining;
                }
                $remaining_err = stream_get_contents($proc['pipes'][2]);
                if ($remaining_err) {
                    $this->running_processes[$i]['stderr'] .= $remaining_err;
                }

                fclose($proc['pipes'][1]);
                fclose($proc['pipes'][2]);
                proc_close($proc['process']);

                $exit_code = $status['exitcode'];
                $payloads  = $proc['payloads'];
                $elapsed   = time() - $proc['started'];
                $site_id   = $payloads[0]->site_id;
                $count     = count($payloads);

                if ($exit_code === 0) {
                    Worker::log(sprintf(
                        '[W%d][DONE] Batch: %d jobs on site %d (%ds)',
                        $worker_id,
                        $count,
                        $site_id,
                        $elapsed
                    ));
                } else {
                    $error_msg = trim($this->running_processes[$i]['stderr'] ?: $this->running_processes[$i]['stdout']);
                    if (strlen($error_msg) > 500) {
                        $error_msg = substr($error_msg, 0, 500) . '...';
                    }
                    Worker::log(sprintf(
                        '[W%d][FAIL] Batch: %d jobs on site %d (exit %d, %ds): %s',
                        $worker_id,
                        $count,
                        $site_id,
                        $exit_code,
                        $elapsed,
                        $error_msg
                    ));
                }

                $this->release_running_cron_site_lock($proc);
                unset($this->running_processes[$i]);
                $this->running_jobs--;
                continue;
            }

            // Timeout check
            if (time() - $proc['started'] > $this->batch_timeout) {
                $payloads = $proc['payloads'];
                $pid = $status['pid'];
                $this->terminate_and_reap_process($proc);

                Worker::log(sprintf(
                    '[W%d][TIMEOUT] Batch: %d jobs on site %d exceeded %ds limit (pid %d)',
                    $worker_id,
                    count($payloads),
                    $payloads[0]->site_id,
                    $this->batch_timeout,
                    $pid
                ));

                $this->release_running_cron_site_lock($proc);
                unset($this->running_processes[$i]);
                $this->running_jobs--;
            }
        }
        // Re-index to prevent gaps
        $this->running_processes = array_values($this->running_processes);
        $this->finish_draining();
    }

    /**
     * Stop an active child process and reap its resources.
     */
    private function terminate_and_reap_process(array $proc): void
    {
        proc_terminate($proc['process'], 9);
        fclose($proc['pipes'][1]);
        fclose($proc['pipes'][2]);
        proc_close($proc['process']);
    }

    /**
     * Scan all multisite blogs for pending WP Cron events and AS actions.
     */
    private function rescan_all_jobs(): void
    {
        $sites = get_sites(['number' => 0, 'fields' => 'ids'] + Config::RUNNABLE_SITES);
        $sovereign_sites = $this->sovereign_site_entries();
        $excluded_networks = null;
        try {
            $excluded_networks = array_fill_keys(Config::excluded_isolated_network_ids(), true);
        } catch (\Throwable $e) {
            Worker::log('[RESCAN][ISOLATED][BLOCKED] Dedicated-network exclusion inventory is unavailable.');
        }

        $registry_available = true;
        try {
            $all_isolated_networks = $this->isolated_network_entries(false, true);
        } catch (\Throwable $e) {
            $registry_available = false;
            $all_isolated_networks = [];
            Worker::log('[RESCAN][ISOLATED][BLOCKED] Isolated-network registry is unavailable.');
        }
        $isolated_networks = $excluded_networks === null || !$registry_available
            ? []
            : array_diff_key($all_isolated_networks, $excluded_networks);

        $current_blog_id = get_current_blog_id();
        $current_site = get_site($current_blog_id);
        $current_network_id = $current_site ? (int) $current_site->site_id : 0;

        foreach ($sites as $site_id) {
            $site_id = (int) $site_id;
            if (isset($sovereign_sites[$site_id])) {
                continue;
            }

            $site = get_site($site_id);
            $network_id = $site ? (int) $site->site_id : 0;
            if ((!$registry_available || $excluded_networks === null) && $network_id !== $current_network_id) {
                continue;
            }
            if (isset($all_isolated_networks[$network_id])
                || ($excluded_networks !== null && isset($excluded_networks[$network_id]))
            ) {
                continue;
            }

            switch_to_blog($site_id);

            // Flush stale object cache so we read fresh data from DB.
            wp_cache_delete('cron', 'options');
            wp_cache_delete('alloptions', 'options');

            // Action Scheduler can store actions in either the root tables or
            // per-site tables. Only scan the currently switched site when its
            // Action Scheduler tables exist so missing legacy tables do not
            // produce noisy database errors or duplicate root-site timers.
            $this->rescan_action_scheduler_jobs();

            // Scan WP Cron
            $crons = _get_cron_array();
            if (is_array($crons)) {
                $seen_cron_signatures = [];
                foreach ($crons as $timestamp => $hooks) {
                    if (!is_array($hooks)) {
                        continue;
                    }
                    foreach ($hooks as $hook => $events) {
                        if (Cron_Event_Filter::should_bypass($hook)) {
                            continue;
                        }

                        foreach ($events as $event) {
                            $signature = Cron_Event_Filter::signature($hook, $event, (int) $timestamp);
                            if (isset($seen_cron_signatures[$signature])) {
                                continue;
                            }
                            $seen_cron_signatures[$signature] = true;

                            $event_obj = (object) array_merge($event, [
                                'hook'      => $hook,
                                'timestamp' => $timestamp,
                            ]);
                            $payload = Job_Payload::from_cron_event($event_obj);
                            $this->schedule_timer($payload);
                        }
                    }
                }
            }
            restore_current_blog();
        }

        foreach ($sovereign_sites as $site_id => $entry) {
            $this->rescan_sovereign_site_jobs((int) $site_id, $entry);
        }

        foreach ($isolated_networks as $network_id => $entry) {
            $this->rescan_isolated_network_jobs((int) $network_id, $entry);
        }

        if ($current_blog_id !== get_current_blog_id()) {
            switch_to_blog($current_blog_id);
        }
    }

    private function is_rescan_coordinator(int $worker_id): bool
    {
        return $worker_id === 0;
    }

    private function run_full_rescan(int $worker_id): void
    {
        if ($this->is_draining) {
            return;
        }
        if ($this->is_rescanning) {
            Worker::log(sprintf('[W%d][RESCAN] Previous full-network rescan still running; skipping overlap.', $worker_id));
            return;
        }

        if ($this->active_scan_process !== null) {
            Worker::log(sprintf('[W%d][RESCAN] Scanner process is still active; skipping overlap.', $worker_id));
            return;
        }

        $this->is_rescanning = true;
        $this->last_rescan_started = time();

        if (!$this->start_full_rescan($worker_id)) {
            $this->finish_full_rescan();
        }
    }

    private function start_full_rescan(int $worker_id): bool
    {
        if ($this->scan_script === '' || !file_exists($this->scan_script)) {
            Worker::log(sprintf('[W%d][RESCAN][ERROR] Missing full-network scan script.', $worker_id));
            return false;
        }

        $process = proc_open([PHP_BINARY, ...Config::cli_opcache_args(), $this->scan_script, '--stdin'], [
            0 => ['pipe', 'r'],
            1 => ['pipe', 'w'],
            2 => ['pipe', 'w'],
        ], $pipes);

        if (!is_resource($process)) {
            Worker::log(sprintf('[W%d][RESCAN][ERROR] Failed to spawn full-network scanner.', $worker_id));
            return false;
        }

        $payload = json_encode([
            'site_url'           => 'https://' . $this->primary_domain . '/',
            'full_network'       => true,
            'scheduling_horizon' => $this->scheduling_horizon,
            'scan_timeout'       => $this->scan_timeout,
        ]);
        if ($payload === false || fwrite($pipes[0], $payload) === false) {
            fclose($pipes[0]);
            fclose($pipes[1]);
            fclose($pipes[2]);
            proc_terminate($process, 9);
            proc_close($process);
            Worker::log(sprintf('[W%d][RESCAN][ERROR] Failed to send scanner configuration.', $worker_id));
            return false;
        }

        fclose($pipes[0]);
        stream_set_blocking($pipes[1], false);
        stream_set_blocking($pipes[2], false);
        $this->active_scan_process = [
            'process' => $process,
            'pipes'   => $pipes,
            'started' => time(),
            'stdout'  => '',
            'stderr'  => '',
        ];

        return true;
    }

    private function poll_full_rescan(int $worker_id): void
    {
        if ($this->active_scan_process === null) {
            return;
        }

        $scan = $this->active_scan_process;
        foreach ([1 => 'stdout', 2 => 'stderr'] as $pipe_id => $stream) {
            $output = stream_get_contents($scan['pipes'][$pipe_id]);
            if ($output !== false && $output !== '') {
                $this->active_scan_process[$stream] .= $output;
            }
        }

        $status = proc_get_status($scan['process']);
        if ($status['running']) {
            if (time() - $scan['started'] >= $this->scan_timeout) {
                $pid = (int) ($status['pid'] ?? 0);
                $this->terminate_active_scan();
                Worker::log(sprintf(
                    '[W%d][RESCAN][TIMEOUT] Full-network scan exceeded %ds limit (pid %d).',
                    $worker_id,
                    $this->scan_timeout,
                    $pid
                ));
                $this->finish_full_rescan();
            }
            return;
        }

        foreach ([1 => 'stdout', 2 => 'stderr'] as $pipe_id => $stream) {
            $remaining = stream_get_contents($scan['pipes'][$pipe_id]);
            if ($remaining !== false && $remaining !== '') {
                $this->active_scan_process[$stream] .= $remaining;
            }
            fclose($scan['pipes'][$pipe_id]);
        }
        $close_code = proc_close($scan['process']);

        $stdout = $this->active_scan_process['stdout'];
        $stderr = $this->active_scan_process['stderr'];
        $this->active_scan_process = null;
        $exit_code = (int) $status['exitcode'];
        if ($exit_code === -1) {
            $exit_code = $close_code;
        }

        if ($exit_code !== 0) {
            Worker::log(sprintf(
                '[W%d][RESCAN][FAIL] Full-network scanner exited with code %d (%s).',
                $worker_id,
                $exit_code,
                $this->sovereign_scan_diagnostic('stderr', $stderr)
            ));
            $this->finish_full_rescan();
            return;
        }

        if ($stderr !== '') {
            Worker::log(sprintf(
                '[W%d][RESCAN][WARN] Full-network scanner reported partial failures (%s).',
                $worker_id,
                $this->sovereign_scan_diagnostic('stderr', $stderr)
            ));
        }

        $scheduled = $this->schedule_scan_output($stdout, $stderr, $worker_id);
        Worker::log(sprintf(
            '[W%d][RESCAN][DONE] Loaded %d jobs within the %ds scheduling horizon.',
            $worker_id,
            $scheduled,
            $this->scheduling_horizon
        ));
        $this->finish_full_rescan();
    }

    private function schedule_scan_output(string $stdout, string $stderr, int $worker_id): int
    {
        if ($stdout === '') {
            Worker::log(sprintf(
                '[W%d][RESCAN][FAIL] Full-network scanner returned empty output (%s).',
                $worker_id,
                $this->sovereign_scan_diagnostic('stderr', $stderr)
            ));
            return 0;
        }

        try {
            $payloads = json_decode($stdout, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            Worker::log(sprintf(
                '[W%d][RESCAN][FAIL] Full-network scanner returned invalid JSON (%s; %s; %s).',
                $worker_id,
                $e->getMessage(),
                $this->sovereign_scan_diagnostic('stdout', $stdout),
                $this->sovereign_scan_diagnostic('stderr', $stderr)
            ));
            return 0;
        }

        if (!array_is_list($payloads)) {
            Worker::log(sprintf('[W%d][RESCAN][FAIL] Full-network scanner returned an invalid payload shape.', $worker_id));
            return 0;
        }

        $validated_payloads = [];
        foreach ($payloads as $payload_data) {
            if (!is_array($payload_data)) {
                Worker::log(sprintf('[W%d][RESCAN][FAIL] Full-network scanner returned an invalid payload shape.', $worker_id));
                return 0;
            }
            try {
                $validated_payloads[] = new Job_Payload($payload_data);
            } catch (\Throwable $e) {
                Worker::log(sprintf('[W%d][RESCAN][FAIL] Full-network scanner returned invalid routing metadata (%s).', $worker_id, $e->getMessage()));
                return 0;
            }
        }

        $pending_before = count($this->pending_timers);
        foreach ($validated_payloads as $payload) {
            $this->schedule_timer($payload);
        }

        return count($this->pending_timers) - $pending_before;
    }

    private function finish_full_rescan(): void
    {
        $this->last_rescan_finished = time();
        $this->last_rescan_duration = max(0, $this->last_rescan_finished - $this->last_rescan_started);
        $this->is_rescanning = false;
    }

    private function terminate_active_scan(): void
    {
        if ($this->active_scan_process === null) {
            return;
        }

        proc_terminate($this->active_scan_process['process'], 9);
        foreach ([1, 2] as $pipe_id) {
            if (is_resource($this->active_scan_process['pipes'][$pipe_id])) {
                fclose($this->active_scan_process['pipes'][$pipe_id]);
            }
        }
        proc_close($this->active_scan_process['process']);
        $this->active_scan_process = null;
    }

    /**
     * Load sovereign tenant entries from the generated multi-tenancy registry.
     *
     * Sovereign tenants must be scanned in a fresh PHP process bootstrapped with
     * their own domain. switch_to_blog() in the root worker would target
     * wp_<blog_id>_* tables inside the tenant DB, but sovereign tenant tables use
     * the tenant-local wp_ prefix.
     *
     * @return array<int, array>
     */
    private function sovereign_site_entries(): array
    {
        if (!defined('WP_CONTENT_DIR')) {
            return [];
        }

        $path = WP_CONTENT_DIR . '/site-registry.data.json';
        if (!is_readable($path)) {
            return [];
        }

        $json = file_get_contents($path);
        $data = json_decode($json ?: '', true);
        if (!is_array($data) || empty($data['sites']) || !is_array($data['sites'])) {
            return [];
        }

        $entries = [];
        foreach ($data['sites'] as $site_id => $entry) {
            if (!is_array($entry)) {
                continue;
            }
            if (($entry['isolation_model'] ?? '') !== 'sovereign') {
                continue;
            }
            if (($entry['status'] ?? 'active') !== 'active') {
                continue;
            }
            if (empty($entry['domains']) || !is_array($entry['domains'])) {
                continue;
            }

            $entries[(int) $site_id] = $entry;
        }

        return $entries;
    }

    /**
     * Load routable isolated networks from the generated network registry.
     *
     * The registry is read on every full rescan so newly provisioned tenant
     * databases are picked up without restarting the worker.
     *
     * @return array<int, array>
     */
    private function isolated_network_entries(bool $exclude_dedicated = true, bool $strict_registry = false): array
    {
        if (!defined('WP_CONTENT_DIR')) {
            return [];
        }

        $excluded_networks = [];
        if ($exclude_dedicated) {
            try {
                $excluded_networks = array_fill_keys(Config::excluded_isolated_network_ids(), true);
            } catch (\Throwable $e) {
                Worker::log('[RESCAN][ISOLATED][BLOCKED] Dedicated-network exclusion inventory is unavailable.');
                return [];
            }
        }

        $path = WP_CONTENT_DIR . '/network-registry.data.json';
        if (!is_readable($path)) {
            if ($strict_registry) {
                throw new \RuntimeException('Isolated-network registry is unavailable');
            }
            return [];
        }

        $json = file_get_contents($path);
        $data = json_decode($json ?: '', true);
        if (!is_array($data) || !array_key_exists('networks', $data) || !is_array($data['networks'])) {
            if ($strict_registry) {
                throw new \RuntimeException('Isolated-network registry is invalid');
            }
            return [];
        }

        $entries = [];
        foreach ($data['networks'] as $registry_id => $entry) {
            if (!is_array($entry) || ($entry['tier'] ?? '') !== 'isolated') {
                continue;
            }
            if (($entry['status'] ?? 'active') !== 'active') {
                continue;
            }

            $network_id = (int) ($entry['network_id'] ?? $entry['id'] ?? $registry_id);
            if ($network_id < 1
                || isset($excluded_networks[$network_id])
                || $this->site_url_from_registry_entry($entry) === ''
            ) {
                continue;
            }

            $entries[$network_id] = $entry;
        }

        return $entries;
    }

    private function rescan_sovereign_site_jobs(int $site_id, array $entry): void
    {
        $this->rescan_registry_jobs('SOVEREIGN', 'site', $site_id, $entry, [
            'site_id' => $site_id,
        ]);
    }

    private function rescan_isolated_network_jobs(int $network_id, array $entry): void
    {
        $this->rescan_registry_jobs('ISOLATED', 'network', $network_id, $entry, [
            'isolated_network_id' => $network_id,
        ]);
    }

    private function rescan_registry_jobs(
        string $registry_kind,
        string $subject,
        int $registry_id,
        array $entry,
        array $routing
    ): void {
        if ($this->scan_script === '' || !file_exists($this->scan_script)) {
            Worker::log(sprintf('[RESCAN][%s][ERROR] Missing scan script for %s %d', $registry_kind, $subject, $registry_id));
            return;
        }

        $site_url = $this->site_url_from_registry_entry($entry);
        if ($site_url === '') {
            Worker::log(sprintf('[RESCAN][%s][ERROR] Missing tenant domain for %s %d', $registry_kind, $subject, $registry_id));
            return;
        }

        $opcache_args = implode('', array_map(static fn($a) => escapeshellarg($a) . ' ', Config::cli_opcache_args()));
        $cmd = sprintf('php %s%s --stdin', $opcache_args, escapeshellarg($this->scan_script));
        $process = proc_open($cmd, [
            0 => ['pipe', 'r'],
            1 => ['pipe', 'w'],
            2 => ['pipe', 'w'],
        ], $pipes);

        if (!is_resource($process)) {
            Worker::log(sprintf('[RESCAN][%s][ERROR] Failed to spawn scan for %s %d', $registry_kind, $subject, $registry_id));
            return;
        }

        fwrite($pipes[0], json_encode(array_merge($routing, [
            'site_url' => $site_url,
        ])));
        fclose($pipes[0]);

        $stdout = stream_get_contents($pipes[1]);
        $stderr = stream_get_contents($pipes[2]);
        fclose($pipes[1]);
        fclose($pipes[2]);
        $exit_code = proc_close($process);

        if ($exit_code !== 0) {
            Worker::log(sprintf(
                '[RESCAN][%s][FAIL] %s %d scan exited with code %d (%s)',
                $registry_kind,
                ucfirst($subject),
                $registry_id,
                $exit_code,
                $this->sovereign_scan_diagnostic('stderr', (string) $stderr)
            ));
            return;
        }

        if ($stdout === '') {
            Worker::log(sprintf(
                '[RESCAN][%s][FAIL] %s %d scan returned empty output (%s)',
                $registry_kind,
                ucfirst($subject),
                $registry_id,
                $this->sovereign_scan_diagnostic('stderr', (string) $stderr)
            ));
            return;
        }

        try {
            $payloads = json_decode($stdout, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            Worker::log(sprintf(
                '[RESCAN][%s][FAIL] %s %d scan returned invalid JSON (%s; %s; %s)',
                $registry_kind,
                ucfirst($subject),
                $registry_id,
                $e->getMessage(),
                $this->sovereign_scan_diagnostic('stdout', $stdout),
                $this->sovereign_scan_diagnostic('stderr', (string) $stderr)
            ));
            return;
        }

        if (!array_is_list($payloads)) {
            Worker::log(sprintf(
                '[RESCAN][%s][FAIL] %s %d scan returned an invalid payload shape (%s)',
                $registry_kind,
                ucfirst($subject),
                $registry_id,
                $this->sovereign_scan_diagnostic('stdout', $stdout)
            ));
            return;
        }

        $validated_payloads = [];
        foreach ($payloads as $payload_data) {
            if (!is_array($payload_data)) {
                Worker::log(sprintf(
                    '[RESCAN][%s][FAIL] %s %d scan returned an invalid payload shape (%s)',
                    $registry_kind,
                    ucfirst($subject),
                    $registry_id,
                    $this->sovereign_scan_diagnostic('stdout', $stdout)
                ));
                return;
            }

            try {
                $payload = new Job_Payload($payload_data);
            } catch (\Throwable $e) {
                Worker::log(sprintf(
                    '[RESCAN][%s][FAIL] %s %d scan returned invalid routing metadata (%s)',
                    $registry_kind,
                    ucfirst($subject),
                    $registry_id,
                    $e->getMessage()
                ));
                return;
            }

            if ($registry_kind === 'ISOLATED' && !$payload->routes_to_isolated_network($registry_id)) {
                Worker::log(sprintf(
                    '[RESCAN][ISOLATED][FAIL] Network %d scan did not route to the expected isolated network',
                    $registry_id
                ));
                return;
            }

            $validated_payloads[] = $payload;
        }

        foreach ($validated_payloads as $payload) {
            $this->schedule_timer($payload);
        }
    }

    private function sovereign_scan_diagnostic(string $stream, string $output): string
    {
        return sprintf(
            '%s_bytes=%d %s_sha256=%s',
            $stream,
            strlen($output),
            $stream,
            substr(hash('sha256', $output), 0, 12)
        );
    }

    private function site_url_from_registry_entry(array $entry): string
    {
        $domains = $entry['domains'] ?? [];
        if (!is_array($domains)) {
            $domains = [];
        }
        if (!empty($entry['domain'])) {
            array_unshift($domains, $entry['domain']);
        }

        foreach ($domains as $domain) {
            $domain = trim((string) $domain);
            if ($domain !== '') {
                return 'https://' . $domain . '/';
            }
        }

        return '';
    }

    private function rescan_action_scheduler_jobs(): void
    {
        if ($this->is_draining) {
            return;
        }
        if (!function_exists('as_get_scheduled_actions')) {
            return;
        }

        if (!$this->action_scheduler_tables_exist()) {
            return;
        }

        try {
            $actions = as_get_scheduled_actions([
                'status'   => \ActionScheduler_Store::STATUS_PENDING,
                'per_page' => 500,
            ]);
        } catch (\Throwable $e) {
            Worker::log(sprintf(
                '[RESCAN][ACTION_SCHEDULER][FAIL] Site %d scan failed: %s',
                get_current_blog_id(),
                $e->getMessage()
            ));
            return;
        }

        foreach ($actions as $action_id => $action) {
            $payload = Job_Payload::from_as_action($action_id);
            if ($payload) {
                $this->schedule_timer($payload);
            }
        }
    }

    private function action_scheduler_tables_exist(): bool
    {
        global $wpdb;

        foreach (['actions', 'groups'] as $suffix) {
            $table = $wpdb->prefix . 'actionscheduler_' . $suffix;
            $found = $wpdb->get_var($wpdb->prepare('SHOW TABLES LIKE %s', $wpdb->esc_like($table)));
            if ($found !== $table) {
                return false;
            }
        }

        return true;
    }

    /**
     * Atomically claim a job via INSERT IGNORE into the lock table.
     */
    private function claim_job(string $job_key): bool
    {
        global $wpdb;
        $table = $wpdb->base_prefix . 'qw_job_locks';

        $wpdb->query("DELETE FROM `$table` WHERE claimed_at < DATE_SUB(NOW(), INTERVAL 5 MINUTE)");

        $result = $wpdb->query($wpdb->prepare(
            "INSERT IGNORE INTO `$table` (lock_key, claimed_at) VALUES (%s, NOW())",
            $job_key
        ));

        return $result === 1;
    }

    /**
     * Claim the network-wide WP-Cron execution lease for a site.
     */
    private function claim_cron_site_lock(int $site_id): ?string
    {
        global $wpdb;

        if ($site_id < 1) {
            return null;
        }

        try {
            $owner_token = bin2hex(random_bytes(16));
        } catch (\Throwable $e) {
            Worker::log(sprintf('[LOCK][ERROR] Failed to create a cron site-lock token for site %d: %s', $site_id, $e->getMessage()));
            return null;
        }

        $table = $wpdb->base_prefix . 'qw_cron_site_locks';
        $ttl = self::QW_CRON_SITE_LOCK_TTL_SECONDS;
        $result = $wpdb->query($wpdb->prepare(
            "INSERT INTO `$table` (site_id, owner_token, expires_at) "
            . "VALUES (%d, %s, DATE_ADD(NOW(), INTERVAL $ttl SECOND)) "
            . 'ON DUPLICATE KEY UPDATE '
            . 'owner_token = IF(expires_at < NOW(), VALUES(owner_token), owner_token), '
            . 'expires_at = IF(expires_at < NOW(), VALUES(expires_at), expires_at)',
            $site_id,
            $owner_token
        ));

        if ($result === false) {
            return null;
        }

        // Do not rely on affected-row semantics: clients using FOUND_ROWS can
        // report a no-op duplicate-key update as successful.
        $current_owner = $wpdb->get_var($wpdb->prepare(
            "SELECT owner_token FROM `$table` WHERE site_id = %d",
            $site_id
        ));

        return is_string($current_owner) && hash_equals($owner_token, $current_owner) ? $owner_token : null;
    }

    /**
     * Extend a site lease while its subprocess is still running.
     */
    private function refresh_cron_site_lock(int $site_id, string $owner_token): bool
    {
        global $wpdb;

        $table = $wpdb->base_prefix . 'qw_cron_site_locks';
        $ttl = self::QW_CRON_SITE_LOCK_TTL_SECONDS;
        $result = $wpdb->query($wpdb->prepare(
            "UPDATE `$table` SET expires_at = DATE_ADD(NOW(), INTERVAL $ttl SECOND) "
            . 'WHERE site_id = %d AND owner_token = %s',
            $site_id,
            $owner_token
        ));

        return $result === 1;
    }

    /**
     * Release a site lease only when this worker still owns it.
     */
    private function release_cron_site_lock(int $site_id, string $owner_token): void
    {
        global $wpdb;

        if ($site_id < 1 || $owner_token === '') {
            return;
        }

        $table = $wpdb->base_prefix . 'qw_cron_site_locks';
        $wpdb->query($wpdb->prepare(
            "DELETE FROM `$table` WHERE site_id = %d AND owner_token = %s",
            $site_id,
            $owner_token
        ));
    }

    /**
     * Release the optional WP-Cron lease attached to a subprocess record.
     */
    private function release_running_cron_site_lock(array $process): void
    {
        $owner_token = (string) ($process['cron_site_lock_owner'] ?? '');
        $payloads = $process['payloads'] ?? [];
        if ($owner_token === '' || empty($payloads)) {
            return;
        }

        $this->release_cron_site_lock($payloads[0]->site_id, $owner_token);
    }

    /**
     * Handle incoming socket commands (status, restart).
     */
    private function handle_command($connection, array $cmd): void
    {
        switch ($cmd['command']) {
            case 'status':
                $mem_mb = memory_get_usage(true) / 1024 / 1024;
                $uptime = time() - $this->start_time;
                $hours  = floor($uptime / 3600);
                $mins   = floor(($uptime % 3600) / 60);
                $secs   = $uptime % 60;

                $running_details = [];
                foreach ($this->running_processes as $proc) {
                    $hooks = [];
                    $site_id = 0;
                    $count = 0;
                    if (!empty($proc['payloads'])) {
                        $site_id = $proc['payloads'][0]->site_id;
                        $count = count($proc['payloads']);
                        foreach ($proc['payloads'] as $p) {
                            $hooks[$p->hook] = true;
                        }
                    }
                    $running_details[] = [
                        'hook'    => implode(', ', array_keys($hooks)),
                        'site_id' => $site_id,
                        'count'   => $count,
                        'elapsed' => time() - $proc['started'],
                        'lane'    => $proc['lane'] ?? 'wp_cron',
                    ];
                }

                $response = json_encode([
                    'pid'             => getmypid(),
                    'uptime'          => sprintf('%dh %dm %ds', $hours, $mins, $secs),
                    'uptime_seconds'  => $uptime,
                    'pending_timers'  => count($this->pending_timers),
                    'pending_by_source' => $this->pending_payload_counts_by('source'),
                    'pending_by_hook' => $this->pending_payload_counts_by('hook'),
                    'pending_cron_batches' => $this->pending_cron_count(),
                    'pending_as_batches' => $this->pending_action_scheduler_count(),
                    'running_jobs'    => $this->running_jobs,
                    'running_cron_jobs' => $this->running_cron_count(),
                    'running_as_jobs' => $this->running_action_scheduler_count(),
                    'cron_lanes'      => $this->cron_lane_statuses(),
                    'as_lanes'        => $this->action_scheduler_lane_statuses(),
                    'running_cron_lanes' => $this->running_cron_counts(),
                    'pending_cron_lanes' => $this->pending_cron_counts(),
                    'running_as_lanes' => $this->running_action_scheduler_counts(),
                    'pending_as_lanes' => $this->pending_action_scheduler_counts(),
                    'memory'          => sprintf('%.1f MB', $mem_mb),
                    'ready'           => $this->is_ready,
                    'failure_reason'  => $this->failure_reason,
                    'draining'        => $this->is_draining,
                    'drain_reason'    => $this->drain_reason,
                    'running_details' => $running_details,
                    'rescan'          => [
                        'in_progress' => $this->is_rescanning,
                        'horizon' => $this->scheduling_horizon,
                        'last_started' => $this->last_rescan_started,
                        'last_finished' => $this->last_rescan_finished,
                        'last_duration' => $this->last_rescan_duration,
                    ],
                ]);
                $connection->close($response . "\n");
                break;

            case 'restart':
                Worker::log('[COMMAND] Drain and recycle requested.');
                $connection->close();
                $this->begin_draining('operator request');
                break;

            default:
                $connection->close();
                break;
        }
    }

    private function pending_payload_counts_by(string $field): array
    {
        $counts = [];
        foreach ($this->pending_payloads_for_status() as $payload) {
            $value = $field === 'hook' ? $payload->hook : $payload->source;
            if ($value === '') {
                $value = 'unknown';
            }
            $counts[$value] = ($counts[$value] ?? 0) + 1;
        }

        arsort($counts);

        return $counts;
    }

    /**
     * @return list<Job_Payload>
     */
    private function pending_payloads_for_status(): array
    {
        $payloads = array_values($this->pending_timer_payloads);

        foreach ($this->pending_batch as $site_batches) {
            foreach ($site_batches as $site_payloads) {
                foreach ($site_payloads as $payload) {
                    $payloads[] = $payload;
                }
            }
        }

        foreach ($this->pending_as_batch as $site_batches) {
            foreach ($site_batches as $site_payloads) {
                foreach ($site_payloads as $payload) {
                    $payloads[] = $payload;
                }
            }
        }

        return $payloads;
    }

    private function action_scheduler_lane_statuses(): array
    {
        $lane_names = [];
        foreach ($this->as_lanes as $lane) {
            if (!empty($lane['name'])) {
                $lane_names[(string) $lane['name']] = true;
            }
        }

        foreach (array_keys($this->pending_action_scheduler_counts()) as $lane) {
            $lane_names[$lane] = true;
        }

        foreach (array_keys($this->running_action_scheduler_counts()) as $lane) {
            $lane_names[$lane] = true;
        }

        if (empty($lane_names)) {
            $lane_names['action_scheduler'] = true;
        }

        $statuses = [];
        $pending_counts = $this->pending_action_scheduler_counts();
        $running_counts = $this->running_action_scheduler_counts();
        foreach (array_keys($lane_names) as $lane) {
            $statuses[$lane] = [
                'pending' => (int) ($pending_counts[$lane] ?? 0),
                'running' => (int) ($running_counts[$lane] ?? 0),
                'max'     => $this->lane_max_concurrent($lane),
                'batch'   => $this->lane_max_batch_size($lane),
            ];
        }

        return $statuses;
    }

    private function cron_lane_statuses(): array
    {
        $lane_names = [];
        foreach ($this->cron_lanes as $lane) {
            if (!empty($lane['name'])) {
                $lane_names[(string) $lane['name']] = true;
            }
        }

        foreach (array_keys($this->pending_cron_counts()) as $lane) {
            $lane_names[$lane] = true;
        }

        foreach (array_keys($this->running_cron_counts()) as $lane) {
            $lane_names[$lane] = true;
        }

        if (empty($lane_names)) {
            $lane_names['wp_cron'] = true;
        }

        $statuses = [];
        $pending_counts = $this->pending_cron_counts();
        $running_counts = $this->running_cron_counts();
        foreach (array_keys($lane_names) as $lane) {
            $statuses[$lane] = [
                'pending' => (int) ($pending_counts[$lane] ?? 0),
                'running' => (int) ($running_counts[$lane] ?? 0),
                'max'     => $this->cron_lane_max_concurrent($lane),
                'batch'   => $this->cron_lane_max_batch_size($lane),
            ];
        }

        return $statuses;
    }

    private function pending_action_scheduler_count(): int
    {
        return array_sum($this->pending_action_scheduler_counts());
    }

    private function pending_cron_count(): int
    {
        return array_sum($this->pending_cron_counts());
    }

    private function pending_cron_counts(): array
    {
        $counts = [];
        foreach ($this->pending_batch as $lane => $site_batches) {
            $counts[$lane] = array_sum(array_map('count', $site_batches));
        }

        return $counts;
    }

    private function pending_action_scheduler_counts(): array
    {
        $counts = [];
        foreach ($this->pending_as_batch as $lane => $site_batches) {
            $counts[$lane] = array_sum(array_map('count', $site_batches));
        }

        return $counts;
    }

    private function running_action_scheduler_counts(): array
    {
        $counts = [];
        foreach ($this->running_processes as $proc) {
            if (!$this->process_has_source($proc, 'action_scheduler')) {
                continue;
            }
            $lane = $proc['lane'] ?? 'wp_cron';
            $counts[$lane] = ($counts[$lane] ?? 0) + 1;
        }

        return $counts;
    }

    private function running_cron_counts(): array
    {
        $counts = [];
        foreach ($this->running_processes as $proc) {
            if (!$this->process_has_source($proc, 'wp_cron')) {
                continue;
            }
            $lane = $proc['lane'] ?? 'wp_cron';
            $counts[$lane] = ($counts[$lane] ?? 0) + 1;
        }

        return $counts;
    }

    private function process_has_source(array $proc, string $source): bool
    {
        foreach (($proc['payloads'] ?? []) as $payload) {
            if ($payload instanceof Job_Payload && $payload->source === $source) {
                return true;
            }
        }

        return false;
    }

    private function running_action_scheduler_count(): int
    {
        return array_sum($this->running_action_scheduler_counts());
    }

    private function running_cron_count(): int
    {
        return array_sum($this->running_cron_counts());
    }

    /**
     * Check memory and uptime limits, trigger restart if exceeded.
     */
    private function maintain_cli_opcache(): void
    {
        if (!Config::cli_opcache_enabled()) {
            return;
        }
        if (Config::cli_opcache_args() === []) {
            Worker::log('[OPCACHE] CLI opcache requested but disabled: extension or cache directory unsafe.');
            return;
        }
        $removed = Config::prune_cli_opcache_orphans() + Config::prune_cli_opcache();
        if ($removed > 0) {
            Worker::log(sprintf('[OPCACHE] Pruned %d stale cache files.', $removed));
        }
    }

    private function check_limits(int $worker_id): void
    {
        if ($this->is_draining) {
            $this->finish_draining();
            return;
        }
        $mem_mb = memory_get_usage(true) / 1024 / 1024;
        $uptime = time() - $this->start_time;

        if ($mem_mb > $this->memory_limit) {
            $this->begin_draining(sprintf('W%d memory %.1fMB > %dMB', $worker_id, $mem_mb, $this->memory_limit));
            return;
        }

        if ($uptime > $this->uptime_limit) {
            $this->begin_draining(sprintf('W%d uptime %ds > %ds', $worker_id, $uptime, $this->uptime_limit));
        }
    }

    private function begin_draining(string $reason): void
    {
        if ($this->is_draining) {
            return;
        }
        $this->is_draining = true;
        $this->drain_reason = $reason;
        Worker::log('[WATCHDOG][DRAIN] ' . $reason . '; waiting for active subprocesses');

        foreach ($this->pending_timers as $timer_id) {
            Timer::del($timer_id);
        }
        $this->pending_timers = [];
        $this->pending_timer_payloads = [];
        // These jobs remain in the durable cron/AS store. Do not delete their
        // ownerless claim keys: another worker may already have renewed them.
        // The replacement scan rediscovers them after the five-minute lease.
        $this->pending_batch = [];
        $this->pending_as_batch = [];
        $this->finish_draining();
    }

    private function finish_draining(): void
    {
        if (!$this->is_draining || $this->recycle_requested
            || $this->running_processes !== [] || $this->active_scan_process !== null) {
            return;
        }
        // Keep polling and refreshing leases until active children finish (or
        // reach their existing per-job/batch/scan timeout). Never abandon an
        // executing callback just because the event-loop child is one hour old.
        $this->recycle_requested = true;
        Worker::log('[WATCHDOG][RECYCLE] Active subprocesses drained; recycling child');
        Worker::stopAll();
    }

    /**
     * Create the job locks table if it doesn't exist.
     */
    public static function ensure_lock_table(): void
    {
        global $wpdb;
        $table = $wpdb->base_prefix . 'qw_job_locks';

        $wpdb->query("CREATE TABLE IF NOT EXISTS `$table` (
            lock_key VARCHAR(64) NOT NULL PRIMARY KEY,
            claimed_at DATETIME NOT NULL,
            KEY claimed_at (claimed_at)
        ) ENGINE=InnoDB"
        );

        $claimed_at_index = $wpdb->get_var($wpdb->prepare(
            "SHOW INDEX FROM `$table` WHERE Key_name = %s",
            'claimed_at'
        ));
        if ($claimed_at_index === null) {
            $wpdb->query("ALTER TABLE `$table` ADD INDEX claimed_at (claimed_at)");
        }

        $cron_site_locks = $wpdb->base_prefix . 'qw_cron_site_locks';
        $wpdb->query("CREATE TABLE IF NOT EXISTS `$cron_site_locks` (
            site_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
            owner_token VARCHAR(64) NOT NULL,
            expires_at DATETIME NOT NULL,
            KEY expires_at (expires_at)
        ) ENGINE=InnoDB"
        );
    }
}
