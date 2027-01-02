<?php

namespace Workerman {
    class Worker
    {
        public int $id = 0;
        public static array $logs = [];
        public static int $stop_calls = 0;

        public static function log(string $message): void
        {
            self::$logs[] = $message;
        }

        public static function stopAll(): void
        {
            self::$stop_calls++;
        }
    }

    class Timer
    {
        public static int $next_id = 1;
        public static array $delays = [];
        public static array $deleted = [];

        public static function del(int $id): void
        {
            self::$deleted[] = $id;
        }

        public static function add($delay, callable $callback, array $args = [], bool $persistent = true): int
        {
            self::$delays[] = $delay;

            return self::$next_id++;
        }
    }
}

namespace WP_CLI\Utils {
    function format_items(string $format, array $items, array $fields): void
    {
    }
}

namespace {
    class WP_CLI
    {
        public static array $errors = [];
        public static array $logs = [];
        public static array $successes = [];

        public static function error(string $message): void
        {
            self::$errors[] = $message;
            throw new RuntimeException($message);
        }

        public static function warning(string $message): void
        {
            self::$logs[] = 'WARNING: ' . $message;
        }

        public static function log(string $message): void
        {
            self::$logs[] = $message;
        }

        public static function success(string $message): void
        {
            self::$successes[] = $message;
        }
    }

    class Test_Connection
    {
        public bool $closed = false;
        public ?string $response = null;

        public function close(?string $response = null): void
        {
            $this->closed = true;
            $this->response = $response;
        }
    }

    class Test_WP_Error
    {
        private string $code;
        private string $message;

        public function __construct(string $code, string $message)
        {
            $this->code    = $code;
            $this->message = $message;
        }

        public function get_error_code(): string
        {
            return $this->code;
        }

        public function get_error_message(): string
        {
            return $this->message;
        }
    }

    class ActionScheduler_Store
    {
        public const STATUS_PENDING = 'pending';
        public const STATUS_FAILED = 'failed';
        public const STATUS_COMPLETE = 'complete';
    }

    class Test_ActionScheduler_Store
    {
        public array $statuses = [];
        public array $action_ids = [];

        public function get_status(int $action_id): string
        {
            $this->action_ids[] = $action_id;
            $status = array_shift($this->statuses);

            if ($status instanceof Throwable) {
                throw $status;
            }

            return (string) $status;
        }
    }

    class ActionScheduler
    {
        public static ?Test_ActionScheduler_Store $store = null;

        public static function store(): Test_ActionScheduler_Store
        {
            return self::$store ??= new Test_ActionScheduler_Store();
        }
    }

    class ActionScheduler_QueueRunner
    {
        public static ?self $runner = null;
        public array $processed_action_ids = [];

        public static function instance(): self
        {
            return self::$runner ??= new self();
        }

        public function process_action(int $action_id): void
        {
            $this->processed_action_ids[] = $action_id;
        }
    }

    class ActionScheduler_QueueCleaner
    {
        public static array $calls = [];

        public function clean_actions(array $statuses, DateTime $cutoff, int $batch_size): array
        {
            self::$calls[] = [$statuses, $cutoff->getTimestamp(), $batch_size];
            return self::$result;
        }

        public static array $result = [];
    }
}

namespace {
    use QueueWorker\Config;
    use QueueWorker\Cron_Event_Filter;
    use QueueWorker\Cron_Interceptor;
    use QueueWorker\Job_Log;
    use QueueWorker\Job_Payload;
    use QueueWorker\Socket_Client;
    use QueueWorker\Worker_Process;

    $_SERVER['HTTP_HOST'] = 'example.test';

    $GLOBALS['test_crons'] = [];
    $GLOBALS['test_current_blog_id'] = 1;
    $GLOBALS['test_sites'] = [1];
    $GLOBALS['test_site_network_ids'] = [];
    $GLOBALS['test_filters'] = [];
    $GLOBALS['test_actions'] = [];
    $GLOBALS['test_switched_blogs'] = [];
    $GLOBALS['test_unscheduled_events'] = [];
    $GLOBALS['test_rescheduled_events'] = [];
    $GLOBALS['test_reschedule_result'] = true;
    $GLOBALS['test_schedules'] = [
        'hourly' => ['interval' => 3600],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_cache_deletes'] = [];
    $GLOBALS['test_ms_switched'] = false;
    $GLOBALS['test_site_url'] = 'https://example.test';
    $GLOBALS['test_site_domain'] = 'example.test';
    $GLOBALS['test_site_path'] = '/';
    $GLOBALS['test_mapping_table_exists'] = false;
    $GLOBALS['test_mapping_row'] = null;
    $GLOBALS['test_canonical_mapping_conflicts'] = 0;

    $worker_entrypoint = file_get_contents(__DIR__ . '/../bin/worker.php');
    assert_true(is_string($worker_entrypoint), 'Worker entrypoint must be readable');
    assert_true(
        str_contains($worker_entrypoint, 'QueueWorker\\Bootstrap::discover_wp_load'),
        'Worker entrypoint must fully qualify Bootstrap before namespace imports are declared'
    );
    assert_true(
        str_contains($worker_entrypoint, "require_once dirname(__DIR__) . '/src/class-bootstrap.php'"),
        'Worker entrypoint must load Bootstrap directly when plugin-local vendor autoload is absent from dist installs'
    );
    assert_true(
        str_contains($worker_entrypoint, 'Worker::$pidFile = $resolved_runtime_dir')
            && str_contains($worker_entrypoint, 'Worker::$statusFile = $resolved_runtime_dir')
            && str_contains($worker_entrypoint, 'Worker::$logFile = $resolved_runtime_dir'),
        'Worker entrypoint must relocate mutable Workerman state for immutable deployments'
    );

    $executor_entrypoint = file_get_contents(__DIR__ . '/../bin/execute-job.php');
    assert_true(is_string($executor_entrypoint), 'Executor entrypoint must be readable');
    assert_true(
        str_contains($executor_entrypoint, "define('QUEUE_WORKER_EXECUTOR_RUNNING', true)"),
        'Executor subprocesses must identify themselves before WordPress loads'
    );
    $executor_discovery = strpos($executor_entrypoint, 'QueueWorker\\Bootstrap::discover_wp_load');
    $executor_abspath = strpos($executor_entrypoint, "define('ABSPATH'");
    $executor_site_autoload = strpos($executor_entrypoint, 'require_once $site_autoload;');
    assert_true(
        $executor_discovery !== false
            && $executor_abspath !== false
            && $executor_site_autoload !== false
            && $executor_discovery < $executor_site_autoload
            && $executor_abspath < $executor_site_autoload,
        'Executor must honor WP_ROOT_PATH and define ABSPATH before loading the site autoloader'
    );
    assert_true(
        str_contains($executor_entrypoint, "require_once dirname(__DIR__) . '/src/class-bootstrap.php'")
            && !str_contains($executor_entrypoint, 'function qw_discover_wp_load'),
        'Executor must use the shared Bootstrap discovery contract in distribution installs'
    );

    $scanner_entrypoint = file_get_contents(__DIR__ . '/../bin/scan-cron.php');
    assert_true(is_string($scanner_entrypoint), 'Scanner entrypoint must be readable');
    $scanner_discovery = strpos($scanner_entrypoint, 'QueueWorker\\Bootstrap::discover_wp_load');
    $scanner_abspath = strpos($scanner_entrypoint, "define('ABSPATH'");
    $scanner_site_autoload = strpos($scanner_entrypoint, 'require_once $site_autoload;');
    assert_true(
        $scanner_discovery !== false
            && $scanner_abspath !== false
            && $scanner_site_autoload !== false
            && $scanner_discovery < $scanner_site_autoload
            && $scanner_abspath < $scanner_site_autoload,
        'Scanner must discover WordPress and define ABSPATH before loading the site autoloader'
    );

    $plugin_entrypoint = file_get_contents(__DIR__ . '/../the-perfect-wp-cron.php');
    assert_true(is_string($plugin_entrypoint), 'Plugin entrypoint must be readable');
    $cleanup_registration = strpos($plugin_entrypoint, "add_action('qw_cleanup_job_log'");
    $executor_early_return = strpos($plugin_entrypoint, 'if ($job_executor_running)');
    assert_true(
        $cleanup_registration !== false && $executor_early_return !== false
            && $cleanup_registration < $executor_early_return,
        'Job executors must register the daily cleanup callback before skipping ordinary request setup'
    );
    assert_true(
        str_contains($plugin_entrypoint, 'if ($queue_worker_running && !$job_executor_running)'),
        'Only non-executor worker processes may skip cron interceptor registration'
    );
    assert_true(
        strpos($plugin_entrypoint, "add_action('init', ['QueueWorker\\\\Cron_Interceptor', 'register'])")
            < strpos($plugin_entrypoint, 'if ($job_executor_running)'),
        'Executor subprocesses must register scheduling interceptors before stopping normal plugin bootstrap'
    );
    assert_true(
        str_contains($plugin_entrypoint, "add_filter('wu_wp_cron_status_override', ['QueueWorker\\\\Socket_Client', 'filter_wp_cron_status_override'])"),
        'Plugin bootstrap must register the Ultimate Multisite cron health override'
    );

    class Test_WPDB
    {
        public string $prefix = 'wp_';
        public string $base_prefix = 'wp_';
        public string $last_error = '';
        public array $queries = [];
        public array $query_results = [];
        public array $cron_site_locks = [];
        public array $expired_cron_site_locks = [];
        public bool $job_lock_table_exists = false;
        public bool $job_lock_has_claimed_at_index = false;
        public int $job_lock_index_add_queries = 0;

        public function prepare(string $query, ...$args): string
        {
            return vsprintf(str_replace('%s', "'%s'", $query), $args);
        }

        public function esc_like(string $text): string
        {
            return $text;
        }

        public function get_var(string $query): ?string
        {
            if (str_contains($query, 'SHOW INDEX FROM `wp_qw_job_locks`') && str_contains($query, "Key_name = 'claimed_at'")) {
                return $this->job_lock_has_claimed_at_index ? 'claimed_at' : null;
            }
            if (preg_match('/SELECT owner_token FROM `wp_qw_cron_site_locks` WHERE site_id = ([0-9]+)/', $query, $matches)) {
                return $this->cron_site_locks[(int) $matches[1]] ?? null;
            }
            if (str_contains($query, 'SHOW TABLES LIKE') && str_contains($query, 'wu_domain_mappings')) {
                return $GLOBALS['test_mapping_table_exists'] ? 'wp_wu_domain_mappings' : null;
            }
            if (str_contains($query, 'COUNT(*)') && str_contains($query, 'wu_domain_mappings')) {
                return (string) $GLOBALS['test_canonical_mapping_conflicts'];
            }
            return null;
        }

        public function get_row(string $query): ?object
        {
            unset($query);
            return $GLOBALS['test_mapping_row'];
        }

        public function query(string $query)
        {
            $this->queries[] = $query;

            if (str_contains($query, 'qw_job_locks')) {
                if (str_starts_with($query, 'CREATE TABLE')) {
                    if (!$this->job_lock_table_exists) {
                        $this->job_lock_table_exists = true;
                        $this->job_lock_has_claimed_at_index = str_contains($query, 'KEY claimed_at (claimed_at)');
                    }
                    return 1;
                }
                if (str_starts_with($query, 'ALTER TABLE')) {
                    $this->job_lock_has_claimed_at_index = true;
                    $this->job_lock_index_add_queries++;
                    return 1;
                }
            }

            if (str_contains($query, 'qw_cron_site_locks')) {
                if (str_starts_with($query, 'CREATE TABLE')) {
                    return 1;
                }
                if (preg_match("/INSERT INTO `wp_qw_cron_site_locks` .*VALUES \\(([0-9]+), '([a-f0-9]+)'/", $query, $matches)) {
                    $site_id = (int) $matches[1];
                    if (isset($this->cron_site_locks[$site_id]) && empty($this->expired_cron_site_locks[$site_id])) {
                        // Emulate a client using CLIENT_FOUND_ROWS, where a
                        // no-op duplicate-key update can report one row.
                        return 1;
                    }
                    $this->cron_site_locks[$site_id] = $matches[2];
                    unset($this->expired_cron_site_locks[$site_id]);
                    return 1;
                }
                if (preg_match("/UPDATE `wp_qw_cron_site_locks` .*WHERE site_id = ([0-9]+) AND owner_token = '([a-f0-9]+)'/", $query, $matches)) {
                    $site_id = (int) $matches[1];
                    return ($this->cron_site_locks[$site_id] ?? '') === $matches[2] ? 1 : 0;
                }
                if (preg_match("/DELETE FROM `wp_qw_cron_site_locks` WHERE site_id = ([0-9]+) AND owner_token = '([a-f0-9]+)'/", $query, $matches)) {
                    $site_id = (int) $matches[1];
                    if (($this->cron_site_locks[$site_id] ?? '') !== $matches[2]) {
                        return 0;
                    }
                    unset($this->cron_site_locks[$site_id]);
                    return 1;
                }
            }

            return $this->query_results === [] ? 1 : array_shift($this->query_results);
        }
    }

    $GLOBALS['wpdb'] = new Test_WPDB();

    function get_site_url(): string
    {
        return $GLOBALS['test_site_url'];
    }

    function get_site(int $site_id): object
    {
        return (object) [
            'domain'  => $GLOBALS['test_site_domain'],
            'path'    => $GLOBALS['test_site_path'],
            'site_id' => $GLOBALS['test_site_network_ids'][$site_id] ?? 1,
        ];
    }

    function get_current_blog_id(): int
    {
        return (int) $GLOBALS['test_current_blog_id'];
    }

    function is_multisite(): bool
    {
        return false;
    }

    function ms_is_switched(): bool
    {
        return (bool) $GLOBALS['test_ms_switched'];
    }

    function wp_get_schedules(): array
    {
        return $GLOBALS['test_schedules'];
    }

    function get_sites(array $args): array
    {
        unset($args);

        return $GLOBALS['test_sites'];
    }

    function switch_to_blog(int $site_id): void
    {
        $GLOBALS['test_current_blog_id'] = $site_id;
        $GLOBALS['test_switched_blogs'][] = $site_id;
        $GLOBALS['test_ms_switched'] = true;
    }

    function restore_current_blog(): void
    {
        $GLOBALS['test_current_blog_id'] = 1;
        $GLOBALS['test_ms_switched'] = false;
    }

    function wp_cache_delete(string $key, string $group): void
    {
        $GLOBALS['test_cache_deletes'][] = [
            'key'   => $key,
            'group' => $group,
        ];
    }

    function add_filter(string $hook_name, callable $callback): void
    {
        $GLOBALS['test_filters'][] = [
            'hook'     => $hook_name,
            'callback' => $callback,
        ];
    }

    function add_action(string $hook_name, callable $callback): void
    {
        $GLOBALS['test_actions'][] = [
            'hook'     => $hook_name,
            'callback' => $callback,
        ];
    }

    function remove_action(string $hook, $callback): void
    {
        $GLOBALS['test_removed_actions'][] = [$hook, $callback];
    }

    function has_action(string $hook)
    {
        return $GLOBALS['test_registered_hooks'][$hook] ?? false;
    }

    function wp_next_scheduled(string $hook)
    {
        return $GLOBALS['test_scheduled_hooks'][$hook] ?? false;
    }

    function wp_schedule_event(int $timestamp, string $schedule, string $hook): bool
    {
        $GLOBALS['test_scheduled_hooks'][$hook] = $timestamp;
        $GLOBALS['test_created_events'][] = [$timestamp, $schedule, $hook];
        return true;
    }

    function wp_schedule_single_event(int $timestamp, string $hook): bool
    {
        $GLOBALS['test_scheduled_hooks'][$hook] = $timestamp;
        $GLOBALS['test_created_events'][] = [$timestamp, '', $hook];
        return true;
    }

    function wp_get_scheduled_event(string $hook)
    {
        if (!isset($GLOBALS['test_scheduled_hooks'][$hook])) {
            return false;
        }
        return (object) ['schedule' => $GLOBALS['test_event_schedule'][$hook] ?? false];
    }

    function wp_clear_scheduled_hook(string $hook): int
    {
        unset($GLOBALS['test_scheduled_hooks'][$hook], $GLOBALS['test_event_schedule'][$hook]);
        $GLOBALS['test_cleared_hooks'][] = $hook;
        return 1;
    }

    function apply_filters(string $hook, $value)
    {
        return $GLOBALS['test_filter_values'][$hook] ?? $value;
    }

    function as_get_datetime_object($timestamp): DateTime
    {
        return (new DateTime())->setTimestamp((int) $timestamp);
    }

    function _get_cron_array(): array
    {
        return $GLOBALS['test_crons'];
    }

    function _set_cron_array(array $crons): bool
    {
        $GLOBALS['test_crons'] = $crons;

        return true;
    }

    function wp_unschedule_event(int $timestamp, string $hook, array $args = []): bool
    {
        $key = md5(serialize($args));

        if (!isset($GLOBALS['test_crons'][$timestamp][$hook][$key])) {
            return false;
        }

        $GLOBALS['test_unscheduled_events'][] = [
            'timestamp' => $timestamp,
            'hook'      => $hook,
            'args'      => $args,
        ];

        unset($GLOBALS['test_crons'][$timestamp][$hook][$key]);

        if (empty($GLOBALS['test_crons'][$timestamp][$hook])) {
            unset($GLOBALS['test_crons'][$timestamp][$hook]);
        }

        if (empty($GLOBALS['test_crons'][$timestamp])) {
            unset($GLOBALS['test_crons'][$timestamp]);
        }

        return true;
    }

    function wp_reschedule_event(int $timestamp, string $schedule, string $hook, array $args = [], bool $wp_error = false)
    {
        unset($wp_error);
        $GLOBALS['test_rescheduled_events'][] = [
            'timestamp' => $timestamp,
            'schedule'  => $schedule,
            'hook'      => $hook,
            'args'      => $args,
        ];

        if ($GLOBALS['test_reschedule_result'] === true && !isset($GLOBALS['test_schedules'][$schedule])) {
            return new Test_WP_Error('invalid_schedule', 'The schedule does not exist.');
        }

        return $GLOBALS['test_reschedule_result'];
    }

    function is_wp_error($thing): bool
    {
        return $thing instanceof Test_WP_Error;
    }

    function do_action_ref_array(string $hook, array $args): void
    {
        $GLOBALS['test_fired_actions'][] = [
            'hook' => $hook,
            'args' => $args,
        ];
    }

    function assert_true(bool $condition, string $message): void
    {
        if (!$condition) {
            throw new RuntimeException($message);
        }
    }

    function assert_same($expected, $actual, string $message): void
    {
        if ($expected !== $actual) {
            throw new RuntimeException($message . ' Expected ' . var_export($expected, true) . ', got ' . var_export($actual, true));
        }
    }

    function private_property(object $object, string $property)
    {
        $reflection = new ReflectionProperty($object, $property);
        $reflection->setAccessible(true);

        return $reflection->getValue($object);
    }

    function set_private_property(object $object, string $property, mixed $value): void
    {
        $reflection = new ReflectionProperty($object, $property);
        $reflection->setAccessible(true);
        $reflection->setValue($object, $value);
    }

    function set_private_static_property(string $class, string $property, mixed $value): void
    {
        $reflection = new ReflectionProperty($class, $property);
        $reflection->setAccessible(true);
        $reflection->setValue(null, $value);
    }

    function invoke_private(object $object, string $method, array $args = [])
    {
        $reflection = new ReflectionMethod($object, $method);
        $reflection->setAccessible(true);

        return $reflection->invokeArgs($object, $args);
    }

    require_once __DIR__ . '/../src/class-config.php';
    require_once __DIR__ . '/../src/class-cron-event-filter.php';
    require_once __DIR__ . '/../src/class-cron-interceptor.php';
    require_once __DIR__ . '/../src/class-cli-commands.php';
    require_once __DIR__ . '/../src/class-job-log.php';
    require_once __DIR__ . '/../src/class-job-payload.php';
    require_once __DIR__ . '/../src/class-job-executor.php';
    require_once __DIR__ . '/../src/class-socket-client.php';
    require_once __DIR__ . '/../src/class-worker-process.php';
    require_once __DIR__ . '/../src/class-action-scheduler-bridge.php';
    require_once __DIR__ . '/../src/class-systemd-notifier.php';

    $oc_base = sys_get_temp_dir() . '/qw-opcache-test-' . getmypid();
    putenv('QUEUE_WORKER_CLI_OPCACHE');
    assert_same([], QueueWorker\Config::cli_opcache_args(), 'Opcache args must be empty when disabled');
    putenv('QUEUE_WORKER_CLI_OPCACHE=1');
    putenv('QUEUE_WORKER_OPCACHE_DIR=' . $oc_base . '/cache');
    if (extension_loaded('Zend OPcache') && function_exists('posix_geteuid')) {
        $oc_args = QueueWorker\Config::cli_opcache_args();
        assert_same(['-d', 'opcache.enable_cli=1', '-d', 'opcache.file_cache=' . $oc_base . '/cache', '-d', 'opcache.file_cache_only=1'], $oc_args, 'Enabled opcache args must include owned directory');
        $oc_child = 'require ' . var_export(realpath(__DIR__ . '/../src/class-config.php'), true) . '; echo json_encode(QueueWorker\\Config::inherited_cli_opcache_args());';
        $oc_run = static fn(array $flags) => json_decode((string) shell_exec(implode(' ', array_map('escapeshellarg', [PHP_BINARY, ...$flags, '-r', $oc_child]))), true);
        mkdir($oc_base . '/child', 0700);
        $oc_child_args = str_replace($oc_base . '/cache', $oc_base . '/child', $oc_args);
        assert_same($oc_child_args, $oc_run($oc_child_args), 'Nested scanners must inherit the active opcache file cache');
        exec('rm -rf ' . escapeshellarg($oc_base . '/child'));
        assert_same([], $oc_run(['-d', 'opcache.enable_cli=0']), 'Nested scanners must stay plain without a file cache');
        assert_same('0700', substr(sprintf('%o', fileperms($oc_base . '/cache')), -4), 'Opcache directory must be 0700');
        file_put_contents($oc_base . '/cache/old.bin', 'x');
        touch($oc_base . '/cache/old.bin', time() - 30 * 86400);
        file_put_contents($oc_base . '/cache/new.bin', 'x');
        assert_same(1, QueueWorker\Config::prune_cli_opcache(), 'Prune must remove only aged bin files');
        assert_true(file_exists($oc_base . '/cache/new.bin'), 'Prune must keep fresh files');
        unlink($oc_base . '/cache/new.bin');
        $oc_live = $oc_base . '/live';
        mkdir($oc_live, 0700, true);
        file_put_contents($oc_live . '/a.php', '<?php');
        $oc_sys = $oc_base . '/cache/sys1';
        mkdir($oc_sys . $oc_live, 0700, true);
        mkdir($oc_sys . $oc_base . '/gone/sub', 0700, true);
        file_put_contents($oc_sys . $oc_live . '/a.php.bin', 'x');
        file_put_contents($oc_sys . $oc_live . '/b.php.bin', 'x');
        file_put_contents($oc_sys . $oc_base . '/gone/sub/c.php.bin', 'x');
        QueueWorker\Config::prune_cli_opcache_orphans();
        assert_true(file_exists($oc_sys . $oc_live . '/a.php.bin'), 'Orphan prune must keep entries with existing source');
        assert_true(!file_exists($oc_sys . $oc_live . '/b.php.bin'), 'Orphan prune must remove missing source file entries');
        assert_true(!file_exists($oc_sys . $oc_base . '/gone'), 'Orphan prune must remove missing source directories');
        unlink($oc_sys . $oc_live . '/a.php.bin');
        unlink($oc_live . '/a.php');
        rmdir($oc_live);
        QueueWorker\Config::prune_cli_opcache_orphans();
        exec('rm -rf ' . escapeshellarg($oc_base . '/cache/sys1'));
        rmdir($oc_base . '/cache');
        symlink(sys_get_temp_dir(), $oc_base . '/cache');
        assert_same([], QueueWorker\Config::cli_opcache_args(), 'Symlinked opcache directory must be rejected');
        unlink($oc_base . '/cache');
    }
    @rmdir($oc_base);
    putenv('QUEUE_WORKER_CLI_OPCACHE');
    putenv('QUEUE_WORKER_OPCACHE_DIR');

    $original_notify_socket = getenv('NOTIFY_SOCKET');
    putenv('NOTIFY_SOCKET');
    assert_true(QueueWorker\Systemd_Notifier::heartbeat(), 'Non-systemd environments must remain supported');
    putenv('NOTIFY_SOCKET=relative-invalid-socket');
    assert_same(false, QueueWorker\Systemd_Notifier::heartbeat(), 'Invalid notification addresses must fail closed');
    if (function_exists('socket_create') && PHP_OS_FAMILY === 'Linux') {
        $notify_name = 'qw-regression-' . getmypid() . '-' . bin2hex(random_bytes(4));
        $notify_server = socket_create(AF_UNIX, SOCK_DGRAM, 0);
        assert_true($notify_server !== false && socket_bind($notify_server, "\0" . $notify_name), 'Notification fixture must bind its own abstract socket');
        try {
            socket_set_option($notify_server, SOL_SOCKET, SO_RCVTIMEO, ['sec' => 1, 'usec' => 0]);
            putenv('NOTIFY_SOCKET=@' . $notify_name);
            assert_true(QueueWorker\Systemd_Notifier::heartbeat(), 'Heartbeat must reach an abstract systemd-style socket');
            socket_recv($notify_server, $notification, 128, 0);
            assert_same('WATCHDOG=1', $notification, 'Only fixed liveness data may be sent');
        } finally {
            socket_close($notify_server);
        }
    }
    $original_notify_socket === false ? putenv('NOTIFY_SOCKET') : putenv('NOTIFY_SOCKET=' . $original_notify_socket);

    $GLOBALS['test_scheduled_hooks'] = [];
    $GLOBALS['test_created_events'] = [];
    QueueWorker\Action_Scheduler_Bridge::register();
    QueueWorker\Action_Scheduler_Bridge::register();
    assert_same(1, count($GLOBALS['test_created_events']), 'Maintenance registration must not duplicate scheduled cleanup');
    $cleanup_hook = QueueWorker\Action_Scheduler_Bridge::CLEANUP_HOOK;
    assert_same($cleanup_hook, $GLOBALS['test_created_events'][0][2], 'Cleanup must have its own worker-managed hook');
    assert_same(false, Cron_Event_Filter::should_bypass($cleanup_hook), 'Maintenance must not use a bypassed AS runner hook');
    assert_same(300, QueueWorker\Action_Scheduler_Bridge::cleanup_schedule([])['qw_every_five_minutes']['interval'], 'Maintenance cadence must be bounded');
    assert_same('', $GLOBALS['test_created_events'][0][1], 'Cleanup must be a single event');
    $cleanup_now = time();
    $GLOBALS['test_scheduled_hooks'] = [];
    $GLOBALS['test_created_events'] = [];
    QueueWorker\Action_Scheduler_Bridge::cleanup();
    assert_same(1, count($GLOBALS['test_created_events']), 'Cleanup must reschedule exactly once');
    assert_true(abs($GLOBALS['test_created_events'][0][0] - ($cleanup_now + 21600)) <= 2, 'Empty pass must wait the idle interval');
    assert_same(['complete', 'canceled'], ActionScheduler_QueueCleaner::$calls[0][0], 'Cleanup must only target terminal nonfailed statuses');
    assert_same(100, ActionScheduler_QueueCleaner::$calls[0][2], 'Cleanup must cap each status batch');
    assert_true(abs(ActionScheduler_QueueCleaner::$calls[0][1] - ($cleanup_now - 2678400)) <= 1, 'Cleanup must retain 31 days by default');
    $GLOBALS['test_filter_values']['action_scheduler_retention_period'] = 86400 * 60;
    $GLOBALS['test_filter_values']['action_scheduler_default_cleaner_statuses'] = ['complete', 'failed', 'pending'];
    QueueWorker\Action_Scheduler_Bridge::cleanup();
    assert_same(['complete'], ActionScheduler_QueueCleaner::$calls[1][0], 'Filters must not expand cleanup into pending or failed jobs');
    assert_true(abs(ActionScheduler_QueueCleaner::$calls[1][1] - (time() - 86400 * 60)) <= 1, 'Custom retention must be respected');
    $GLOBALS['test_filter_values']['action_scheduler_retention_period'] = 0;
    $invalid_retention_rejected = false;
    try {
        QueueWorker\Action_Scheduler_Bridge::cleanup();
    } catch (RuntimeException $e) {
        $invalid_retention_rejected = true;
    }
    assert_true($invalid_retention_rejected, 'Invalid retention must fail closed');
    assert_same(2, count(ActionScheduler_QueueCleaner::$calls), 'Invalid retention must not invoke the cleaner');
    assert_same(1, count($GLOBALS['test_created_events']), 'Rejected pass must not stack events');
    $GLOBALS['test_filter_values'] = [];
    $GLOBALS['test_scheduled_hooks'] = [];
    $GLOBALS['test_created_events'] = [];
    ActionScheduler_QueueCleaner::$result = range(1, 100);
    QueueWorker\Action_Scheduler_Bridge::cleanup();
    assert_true(abs($GLOBALS['test_created_events'][0][0] - (time() + 300)) <= 2, 'Full batch must drain after 300 s');
    ActionScheduler_QueueCleaner::$result = range(1, 99);
    $GLOBALS['test_scheduled_hooks'] = [];
    $GLOBALS['test_created_events'] = [];
    QueueWorker\Action_Scheduler_Bridge::cleanup();
    assert_true(abs($GLOBALS['test_created_events'][0][0] - (time() + 21600)) <= 2, 'Partial batch must use idle interval');
    ActionScheduler_QueueCleaner::$result = [];
    $GLOBALS['test_scheduled_hooks'] = [$cleanup_hook => 1];
    $GLOBALS['test_event_schedule'][$cleanup_hook] = 'qw_every_five_minutes';
    $GLOBALS['test_created_events'] = [];
    QueueWorker\Action_Scheduler_Bridge::register();
    assert_same(1, count($GLOBALS['test_created_events']), 'Legacy recurring event must be replaced by one single event');
    assert_same([$cleanup_hook], $GLOBALS['test_cleared_hooks'], 'Legacy recurring event must be cleared');
    $GLOBALS['test_scheduled_hooks'] = [];
    $GLOBALS['test_created_events'] = [];
    $GLOBALS['test_registered_hooks']['action_scheduler_run_actions_cleanup_hook'] = 10;
    $GLOBALS['test_scheduled_hooks']['action_scheduler_run_actions_cleanup_hook'] = time() + 60;
    QueueWorker\Action_Scheduler_Bridge::cleanup();
    assert_same(0, count($GLOBALS['test_created_events']), 'Native cleanup must not get a bridge event');
    assert_same(4, count(ActionScheduler_QueueCleaner::$calls), 'An independent native cleaner must not be duplicated');
    $GLOBALS['test_scheduled_hooks'] = [];
    QueueWorker\Action_Scheduler_Bridge::cleanup();
    assert_same(5, count(ActionScheduler_QueueCleaner::$calls), 'A registered but unscheduled native hook must not suppress maintenance');
    $native_handlers = static function (array $registered, array $scheduled): array {
        $GLOBALS['test_actions'] = [];
        $GLOBALS['test_registered_hooks'] = $registered;
        $GLOBALS['test_scheduled_hooks'] = $scheduled;
        QueueWorker\Action_Scheduler_Bridge::register();
        return array_column(array_filter(
            $GLOBALS['test_actions'],
            static fn(array $action): bool => $action['hook'] === 'action_scheduler_run_actions_cleanup_hook'
        ), 'callback');
    };
    $native_hook = 'action_scheduler_run_actions_cleanup_hook';
    assert_same([[QueueWorker\Action_Scheduler_Bridge::class, 'cleanup']], $native_handlers([], []), 'A leftover AS 4.1 cleanup action must have a handler');
    assert_same([], $native_handlers([$native_hook => 10], []), 'The native AS 4.1 handler must not be duplicated');
    assert_same([], $native_handlers([], [$native_hook => time() + 60]), 'An orphaned WP-Cron event must not look like a native cleaner');
    $GLOBALS['test_scheduled_hooks'] = [];
    $GLOBALS['test_registered_hooks'] = [];
    $GLOBALS['test_actions'] = [];
    $GLOBALS['test_filters'] = [];

    $draining_worker = new Worker_Process('/unused/wp-load.php', 'example.test', '/unused/execute-job.php');
    set_private_property($draining_worker, 'is_ready', true);
    set_private_property($draining_worker, 'start_time', time() - 7200);
    set_private_property($draining_worker, 'running_processes', [['payloads' => []]]);
    set_private_property($draining_worker, 'pending_timers', ['deferred' => 987]);
    invoke_private($draining_worker, 'check_limits', [0]);
    assert_true(private_property($draining_worker, 'is_draining'), 'Uptime limit must enter draining state');
    assert_same(0, \Workerman\Worker::$stop_calls, 'Recycling must not stop an active job subprocess');
    assert_true(in_array(987, \Workerman\Timer::$deleted, true), 'Draining must cancel future in-memory timers');
    $drain_connection = new Test_Connection();
    $draining_worker->on_message($drain_connection, '{"hook":"new_job"}');
    assert_same(false, json_decode($drain_connection->response, true)['accepted'], 'Draining must reject new socket work for later rescan');
    invoke_private($draining_worker, 'flush_batches');
    invoke_private($draining_worker, 'run_full_rescan', [0]);
    invoke_private($draining_worker, 'rescan_action_scheduler_jobs');
    assert_same(0, \Workerman\Worker::$stop_calls, 'Drain must keep event-loop polling without starting new work');
    set_private_property($draining_worker, 'running_processes', []);
    set_private_property($draining_worker, 'active_scan_process', ['pending' => true]);
    invoke_private($draining_worker, 'finish_draining');
    assert_same(0, \Workerman\Worker::$stop_calls, 'Recycle must also wait for the active scanner');
    set_private_property($draining_worker, 'active_scan_process', null);
    invoke_private($draining_worker, 'finish_draining');
    invoke_private($draining_worker, 'finish_draining');
    assert_same(1, \Workerman\Worker::$stop_calls, 'Fully drained child must stop exactly once');
    $drain_status_connection = new Test_Connection();
    $draining_worker->on_message($drain_status_connection, '{"command":"status"}');
    assert_same(true, json_decode($drain_status_connection->response, true)['draining'], 'Draining must remain inspectable via status');

    // Exercise real subprocess polling: the child cannot finish until this
    // fixture releases stdin, so this proves recycle does not kill it early.
    $live_process = proc_open([PHP_BINARY, '-r', 'fgets(STDIN); fwrite(STDOUT, "done");'], [
        0 => ['pipe', 'r'], 1 => ['pipe', 'w'], 2 => ['pipe', 'w'],
    ], $live_pipes);
    assert_true(is_resource($live_process), 'Drain fixture must start an owned subprocess');
    try {
        stream_set_blocking($live_pipes[1], false);
        stream_set_blocking($live_pipes[2], false);
        $live_worker = new Worker_Process('/unused/wp-load.php', 'example.test', '/unused/execute-job.php');
        set_private_property($live_worker, 'running_jobs', 1);
        set_private_property($live_worker, 'running_processes', [[
            'process' => $live_process, 'pipes' => $live_pipes,
            'payloads' => [new Job_Payload(['site_id' => 1, 'site_url' => 'https://example.test', 'hook' => 'drain_fixture'])],
            'started' => time(), 'stdout' => '', 'stderr' => '', 'lane' => 'wp_cron',
            'cron_site_lock_owner' => '', 'cron_site_lock_refreshed' => time(),
        ]]);
        $live_worker->on_message(new Test_Connection(), '{"command":"restart"}');
        invoke_private($live_worker, 'poll_processes', [0]);
        assert_true(proc_get_status($live_process)['running'], 'Restart must leave the in-flight subprocess alive');
        assert_same(1, \Workerman\Worker::$stop_calls, 'Restart must defer stopping until the real subprocess completes');
        fclose($live_pipes[0]);
        $poll_deadline = microtime(true) + 3;
        while (private_property($live_worker, 'running_processes') !== [] && microtime(true) < $poll_deadline) {
            usleep(10000);
            invoke_private($live_worker, 'poll_processes', [0]);
        }
        assert_same([], private_property($live_worker, 'running_processes'), 'Polling must reap the completed subprocess before recycling');
        assert_same(2, \Workerman\Worker::$stop_calls, 'A drained operator restart must recycle exactly once');
    } finally {
        foreach ($live_pipes as $pipe) {
            if (is_resource($pipe)) {
                fclose($pipe);
            }
        }
        if (is_resource($live_process)) {
            proc_terminate($live_process);
            proc_close($live_process);
        }
    }

    $payload = new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://tenant.example.test',
        'hook'      => 'as_hook',
        'args'      => ['order_id' => 123],
        'timestamp' => 1710000000,
        'source'    => 'action_scheduler',
        'action_id' => 44,
        'group'     => 'checkout',
    ]);
    $decoded = json_decode($payload->to_json(), true);
    assert_same('checkout', $decoded['group'], 'Action Scheduler group must be serialized');
    assert_same('action_scheduler:7:44', $payload->tracking_key(), 'Action Scheduler identity must use its durable action ID');
    $same_action_different_route = new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://alternate.example.test',
        'hook'      => 'changed_transport_hook',
        'args'      => ['changed' => true],
        'timestamp' => 1710000100,
        'source'    => 'action_scheduler',
        'action_id' => 44,
        'group'     => 'alternate',
    ]);
    assert_same($payload->tracking_key(), $same_action_different_route->tracking_key(), 'Action Scheduler identity must not depend on routing metadata');
    $different_action = new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://tenant.example.test',
        'hook'      => 'as_hook',
        'args'      => ['order_id' => 123],
        'timestamp' => 1710000000,
        'source'    => 'action_scheduler',
        'action_id' => 45,
        'group'     => 'checkout',
    ]);
    assert_true($payload->tracking_key() !== $different_action->tracking_key(), 'Distinct Action Scheduler actions must not collapse');

    $cron_route_a = new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://tenant.example.test',
        'hook'      => 'route_independent_hook',
        'args'      => ['batch' => 1],
        'timestamp' => 2147483647,
        'schedule'  => 'hourly',
        'source'    => 'wp_cron',
    ]);
    $cron_route_b = new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://mapped.example.test',
        'hook'      => 'route_independent_hook',
        'args'      => ['batch' => 1],
        'timestamp' => 2147483647,
        'schedule'  => 'hourly',
        'source'    => 'wp_cron',
    ]);
    assert_same($cron_route_a->tracking_key(), $cron_route_b->tracking_key(), 'WP-Cron identity must not depend on its bootstrap URL');

    putenv('QUEUE_WORKER_SCHEDULING_HORIZON=2147483647');
    $failed_bootstrap_file = tempnam(sys_get_temp_dir(), 'qw-bootstrap-failure-');
    assert_true(false !== $failed_bootstrap_file, 'Bootstrap failure fixture must be created');
    assert_true(
        false !== file_put_contents($failed_bootstrap_file, "<?php throw new \\RuntimeException('intentional bootstrap failure');"),
        'Bootstrap failure fixture must be writable'
    );
    $failed_start_worker = new Worker_Process($failed_bootstrap_file, 'example.test', __FILE__);
    $failed_start_worker->on_worker_start(new \Workerman\Worker());
    assert_same(false, private_property($failed_start_worker, 'is_ready'), 'A bootstrap failure must leave the child running but unavailable');
    assert_true(private_property($failed_start_worker, 'failure_reason') !== '', 'A bootstrap failure must retain an actionable reason');
    $failed_start_status_connection = new Test_Connection();
    $failed_start_worker->on_message($failed_start_status_connection, json_encode(['command' => 'status']));
    $failed_start_status = json_decode((string) $failed_start_status_connection->response, true);
    assert_same(false, $failed_start_status['ready'] ?? null, 'An unavailable worker must report its readiness state');
    assert_true(($failed_start_status['failure_reason'] ?? '') !== '', 'An unavailable worker status response must report its failure reason');
    $failed_start_job_connection = new Test_Connection();
    $failed_start_worker->on_message($failed_start_job_connection, $payload->to_json());
    assert_true($failed_start_job_connection->closed, 'An unavailable worker must reject queued jobs without crashing');
    $failed_start_job_response = json_decode((string) $failed_start_job_connection->response, true);
    assert_same(false, $failed_start_job_response['accepted'] ?? null, 'An unavailable worker must explicitly reject queued jobs');
    assert_same('worker_unavailable', $failed_start_job_response['reason'] ?? null, 'An unavailable worker rejection must identify its state');
    assert_true(unlink($failed_bootstrap_file), 'Bootstrap failure fixture must be removed');

    putenv('QUEUE_WORKER_AS_LANES=' . json_encode([
        [
            'name' => 'checkout_lane',
            'sites' => [7],
            'groups' => ['checkout'],
            'hooks' => ['as_hook'],
            'max_concurrent' => 2,
            'max_batch_size' => 3,
        ],
    ]));
    $worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    $identity_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    invoke_private($identity_worker, 'schedule_timer', [$cron_route_a]);
    invoke_private($identity_worker, 'schedule_timer', [$cron_route_b]);
    assert_same(1, count(private_property($identity_worker, 'pending_timers')), 'Route variants of one WP-Cron event must collapse to one timer');
    $horizon_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    set_private_property($horizon_worker, 'scheduling_horizon', 60);
    invoke_private($horizon_worker, 'schedule_timer', [new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://tenant.example.test',
        'hook'      => 'within_horizon_hook',
        'args'      => [],
        'timestamp' => time() + 30,
        'source'    => 'wp_cron',
    ])]);
    invoke_private($horizon_worker, 'schedule_timer', [new Job_Payload([
        'site_id'   => 7,
        'site_url'  => 'https://tenant.example.test',
        'hook'      => 'beyond_horizon_hook',
        'args'      => [],
        'timestamp' => time() + 3600,
        'source'    => 'wp_cron',
    ])]);
    assert_same(
        1,
        count(private_property($horizon_worker, 'pending_timers')),
        'The worker must not retain timers beyond its bounded scheduling horizon'
    );

    $jitter_mk = fn(array $o) => new Job_Payload($o + [
        'site_id' => 7, 'site_url' => 'https://tenant.example.test', 'hook' => 'jitter_cleanup_hook',
        'args' => [], 'timestamp' => time() + 30, 'schedule' => 'hourly', 'interval' => 3600, 'source' => 'wp_cron',
    ]);
    $jitter_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    assert_same(0, invoke_private($jitter_worker, 'jitter_for', [$jitter_mk([])]), 'Jitter must be off by default');
    set_private_property($jitter_worker, 'schedule_jitter', 600);
    $jitter_a = invoke_private($jitter_worker, 'jitter_for', [$jitter_mk([])]);
    assert_same($jitter_a, invoke_private($jitter_worker, 'jitter_for', [$jitter_mk([])]), 'Jitter must be stable per site and hook');
    assert_true($jitter_a >= 0 && $jitter_a <= 600, 'Jitter must stay within the window');
    assert_true(invoke_private($jitter_worker, 'jitter_for', [$jitter_mk(['interval' => 20])]) <= 10, 'Jitter must be capped at half the interval');
    assert_same(0, invoke_private($jitter_worker, 'jitter_for', [$jitter_mk(['schedule' => '', 'interval' => 0])]), 'One-shot events must not be jittered');
    assert_same(0, invoke_private($jitter_worker, 'jitter_for', [$jitter_mk(['source' => 'action_scheduler'])]), 'Action Scheduler jobs must not be jittered');
    assert_same(0, invoke_private($jitter_worker, 'jitter_for', [$jitter_mk(['timestamp' => time() - 5])]), 'Overdue jobs must not be jittered');
    set_private_property($jitter_worker, 'urgent_hooks', ['jitter_cleanup_hook']);
    assert_same(0, invoke_private($jitter_worker, 'jitter_for', [$jitter_mk([])]), 'Urgent hooks must not be jittered');

    $co_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    $co_ts = time() + 1000;
    $co_mk = fn(array $o) => new Job_Payload($o + [
        'site_id' => 7, 'site_url' => 'https://tenant.example.test', 'hook' => 'co_cleanup_hook',
        'schedule' => 'hourly', 'interval' => 3600, 'timestamp' => $co_ts, 'source' => 'wp_cron',
    ]);
    $co_for = fn(Job_Payload $p) => invoke_private($co_worker, 'coalesced_timestamp_for', [$p]);
    assert_same($co_ts, $co_for($co_mk([])), 'Coalescing must be off by default');
    set_private_property($co_worker, 'coalesce_window', 300);
    set_private_property($co_worker, 'low_priority_hooks', ['co_cleanup_hook']);
    $co_a = $co_for($co_mk([]));
    assert_true($co_a >= $co_ts && $co_a - $co_ts < 300, 'Coalesced start must never be early and within one window');
    assert_same(crc32('7') % 300, $co_a % 300, 'Slot must align to the per-site offset');
    $co_b = $co_for($co_mk(['timestamp' => $co_a - 2]));
    assert_same($co_a, $co_b, 'Same-slot payloads of one site must start together');
    $co_offsets = [];
    foreach ([1, 2, 3, 4, 5, 6] as $co_site) {
        $co_offsets[$co_for($co_mk(['site_id' => $co_site])) % 300] = true;
    }
    assert_true(count($co_offsets) > 1, 'Different sites must use different offsets');
    assert_same($co_ts, $co_for($co_mk(['schedule' => '', 'interval' => 0])), 'One-shots must not be coalesced');
    assert_same($co_ts, $co_for($co_mk(['source' => 'action_scheduler'])), 'Action Scheduler jobs must not be coalesced');
    $co_over = time() - 5;
    assert_same($co_over, $co_for($co_mk(['timestamp' => $co_over])), 'Overdue jobs must not be coalesced');
    set_private_property($co_worker, 'coalesce_exempt_hooks', ['co_*']);
    assert_same($co_ts, $co_for($co_mk([])), 'Exempt hooks must not be coalesced');
    set_private_property($co_worker, 'coalesce_exempt_hooks', []);
    set_private_property($co_worker, 'urgent_hooks', ['co_cleanup_hook']);
    assert_same($co_ts, $co_for($co_mk([])), 'Urgent hooks must not be coalesced');

    Worker_Process::ensure_lock_table();
    assert_true(
        str_contains(implode("\n", $GLOBALS['wpdb']->queries), 'KEY claimed_at (claimed_at)'),
        'New job lock tables must index claimed_at for stale-lock cleanup'
    );
    assert_same(true, $GLOBALS['wpdb']->job_lock_has_claimed_at_index, 'New job lock tables must create the claimed_at index');
    assert_same(0, $GLOBALS['wpdb']->job_lock_index_add_queries, 'New job lock tables must not need a follow-up index migration');
    $GLOBALS['wpdb']->job_lock_has_claimed_at_index = false;
    Worker_Process::ensure_lock_table();
    assert_same(true, $GLOBALS['wpdb']->job_lock_has_claimed_at_index, 'Existing job lock tables must receive the claimed_at index');
    assert_same(1, $GLOBALS['wpdb']->job_lock_index_add_queries, 'Existing job lock tables must add the claimed_at index once');
    Worker_Process::ensure_lock_table();
    assert_same(1, $GLOBALS['wpdb']->job_lock_index_add_queries, 'Job lock index migration must be idempotent');
    assert_true(
        str_contains(implode("\n", $GLOBALS['wpdb']->queries), 'CREATE TABLE IF NOT EXISTS `wp_qw_cron_site_locks`'),
        'Worker startup must provision the shared per-site cron lock table'
    );
    $site_7_owner = invoke_private($worker, 'claim_cron_site_lock', [7]);
    assert_true(is_string($site_7_owner) && $site_7_owner !== '', 'The first worker must claim a site cron lease');
    $second_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    assert_same(null, invoke_private($second_worker, 'claim_cron_site_lock', [7]), 'A second worker must not claim an active lease for the same site');
    $site_8_owner = invoke_private($second_worker, 'claim_cron_site_lock', [8]);
    assert_true(is_string($site_8_owner) && $site_8_owner !== '', 'Different sites must retain parallel cron execution');
    assert_same(true, invoke_private($worker, 'refresh_cron_site_lock', [7, $site_7_owner]), 'The owning worker must refresh its cron site lease');
    $GLOBALS['wpdb']->expired_cron_site_locks[7] = true;
    $replacement_site_7_owner = invoke_private($second_worker, 'claim_cron_site_lock', [7]);
    assert_true(
        is_string($replacement_site_7_owner) && $replacement_site_7_owner !== $site_7_owner,
        'Another worker must be able to replace an expired site lease'
    );
    assert_same(false, invoke_private($worker, 'refresh_cron_site_lock', [7, $site_7_owner]), 'A stale owner must not refresh a replaced site lease');
    invoke_private($worker, 'release_cron_site_lock', [7, $site_7_owner]);
    assert_same(null, invoke_private($worker, 'claim_cron_site_lock', [7]), 'A stale owner must not release another worker\'s site lease');

    $lease_process = proc_open(PHP_BINARY . ' -r ' . escapeshellarg('sleep(5);'), [
        0 => ['pipe', 'r'],
        1 => ['pipe', 'w'],
        2 => ['pipe', 'w'],
    ], $lease_pipes);
    assert_true(is_resource($lease_process), 'Lease-renewal failure fixture must start a subprocess');
    fclose($lease_pipes[0]);
    stream_set_blocking($lease_pipes[1], false);
    stream_set_blocking($lease_pipes[2], false);
    set_private_property($worker, 'running_processes', [[
        'process'                  => $lease_process,
        'pipes'                    => $lease_pipes,
        'payloads'                 => [$payload],
        'started'                  => time(),
        'stdout'                   => '',
        'stderr'                   => '',
        'lane'                     => 'wp_cron',
        'cron_site_lock_owner'     => $site_7_owner,
        'cron_site_lock_refreshed' => time() - 61,
    ]]);
    set_private_property($worker, 'running_jobs', 1);
    invoke_private($worker, 'poll_processes', [0]);
    assert_same([], private_property($worker, 'running_processes'), 'A batch must be reaped when its cron site lease cannot be renewed');
    assert_same(0, private_property($worker, 'running_jobs'), 'A reaped batch must no longer count as running');
    assert_same($replacement_site_7_owner, $GLOBALS['wpdb']->cron_site_locks[7] ?? null, 'A stale worker must not delete the replacement site lease');

    invoke_private($second_worker, 'release_cron_site_lock', [7, $replacement_site_7_owner]);
    $reclaimed_site_7_owner = invoke_private($worker, 'claim_cron_site_lock', [7]);
    assert_true(is_string($reclaimed_site_7_owner) && $reclaimed_site_7_owner !== '', 'A completed batch must release the site for the next worker');
    invoke_private($worker, 'release_cron_site_lock', [7, $reclaimed_site_7_owner]);
    invoke_private($second_worker, 'release_cron_site_lock', [8, $site_8_owner]);

    assert_same('checkout_lane', invoke_private($worker, 'action_scheduler_lane_for', [$payload]), 'AS lane must match by site, group, and hook');
    assert_same('action_scheduler', invoke_private($worker, 'action_scheduler_lane_for', [new Job_Payload([
        'site_id' => 7,
        'site_url' => 'https://tenant.example.test',
        'hook' => 'other_hook',
        'args' => [],
        'timestamp' => 1710000000,
        'source' => 'action_scheduler',
        'group' => 'checkout',
    ])]), 'AS lane must not match when hook differs');

    $scan_fixture = tempnam(sys_get_temp_dir(), 'qw-sovereign-scan-');
    assert_true(false !== $scan_fixture, 'Sovereign scan fixture must be created');
    $sovereign_entry = ['domains' => ['tenant.example.test']];
    $sovereign_worker = new Worker_Process(__FILE__, 'example.test', __FILE__, $scan_fixture);

    assert_true(
        false !== file_put_contents($scan_fixture, "<?php fwrite(STDOUT, \"bootstrap notice\\n[]\");"),
        'Noisy sovereign scan fixture must be writable'
    );
    \Workerman\Worker::$logs = [];
    invoke_private($sovereign_worker, 'rescan_sovereign_site_jobs', [7, $sovereign_entry]);
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'returned invalid JSON'),
        'Noisy subprocess stdout must be rejected instead of scheduling partial jobs'
    );
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'stdout_bytes='),
        'Invalid subprocess JSON diagnostics must be bounded to metadata'
    );

    assert_true(
        false !== file_put_contents($scan_fixture, '<?php fwrite(STDERR, "sensitive bootstrap detail"); exit(7);'),
        'Failed sovereign scan fixture must be writable'
    );
    \Workerman\Worker::$logs = [];
    invoke_private($sovereign_worker, 'rescan_sovereign_site_jobs', [7, $sovereign_entry]);
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'exited with code 7'),
        'Failed subprocesses must report their exit status'
    );
    assert_true(
        !str_contains(implode("\n", \Workerman\Worker::$logs), 'sensitive bootstrap detail'),
        'Failed subprocess diagnostics must not expose stderr contents'
    );

    assert_true(
        false !== file_put_contents($scan_fixture, '<?php'),
        'Empty-output sovereign scan fixture must be writable'
    );
    \Workerman\Worker::$logs = [];
    invoke_private($sovereign_worker, 'rescan_sovereign_site_jobs', [7, $sovereign_entry]);
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'returned empty output'),
        'Empty subprocess output must be distinguishable from invalid JSON'
    );

    assert_true(
        false !== file_put_contents($scan_fixture, '<?php fwrite(STDOUT, "[null]");'),
        'Invalid-shape sovereign scan fixture must be writable'
    );
    \Workerman\Worker::$logs = [];
    invoke_private($sovereign_worker, 'rescan_sovereign_site_jobs', [7, $sovereign_entry]);
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'invalid payload shape'),
        'Malformed payload arrays must not schedule partial jobs'
    );

    assert_true(
        false !== file_put_contents($scan_fixture, '<?php fwrite(STDOUT, "[]");'),
        'Empty-list sovereign scan fixture must be writable'
    );
    \Workerman\Worker::$logs = [];
    invoke_private($sovereign_worker, 'rescan_sovereign_site_jobs', [7, $sovereign_entry]);
    assert_same([], \Workerman\Worker::$logs, 'A valid empty sovereign scan must not be reported as a failure');

    assert_true(
        false !== file_put_contents($scan_fixture, '<?php fwrite(STDOUT, "[{\"site_id\":7,\"site_url\":\"https://tenant.example.test\",\"hook\":\"sovereign_hook\",\"args\":[],\"timestamp\":2147483647,\"source\":\"wp_cron\"}]");'),
        'Valid sovereign scan fixture must be writable'
    );
    \Workerman\Timer::$delays = [];
    \Workerman\Worker::$logs = [];
    invoke_private($sovereign_worker, 'rescan_sovereign_site_jobs', [7, $sovereign_entry]);
    assert_same(1, count(\Workerman\Timer::$delays), 'Valid sovereign payload arrays must continue to schedule normally');
    assert_same([], \Workerman\Worker::$logs, 'Valid sovereign payload arrays must not be reported as failures');

    $scan_script = file_get_contents(__DIR__ . '/../bin/scan-cron.php');
    assert_true(is_string($scan_script), 'Sovereign scan script must be readable');
    assert_true(
        str_contains($scan_script, '$stdout_buffer_level = ob_get_level();') && str_contains($scan_script, 'JSON_THROW_ON_ERROR'),
        'Sovereign scan script must isolate bootstrap output and fail safely when encoding JSON'
    );
    assert_true(unlink($scan_fixture), 'Sovereign scan fixture must be removed');
    assert_true(
        str_contains($scan_script, 'qw_scan_full_network_jobs($scheduling_horizon, $scan_timeout)')
            && str_contains($scan_script, 'qw_scan_registry_jobs([')
            && str_contains($scan_script, '$deadline = time() + $scheduling_horizon;')
            && str_contains($scan_script, "'date_compare' => '<='")
            && str_contains($scan_script, "'date'         => new \DateTime('@' . \$deadline)"),
        'The scanner subprocess must enumerate the full network and reject jobs beyond the scheduling horizon'
    );
    assert_true(
        str_contains($scan_script, 'Job_Payload::enable_lookup_cache();')
            && str_contains($scan_script, 'returning partial results')
            && str_contains($scan_script, "'%' . \$wpdb->esc_like('actionscheduler_') . '%'"),
        'The scanner must cache routing lookups, batch Action Scheduler table probes and stop at its deadline'
    );
    assert_true(
        str_contains($scan_script, "'network_id' => \$current_network_id")
            && str_contains($scan_script, "get_networks(['number' => 0, 'fields' => 'ids'])")
            && str_contains($scan_script, "'shared_network_id' => \$network_id")
            && str_contains($scan_script, '$shared_network_id !== get_current_network_id()')
            && str_contains($scan_script, 'qw_scan_isolated_network_entries(false, true)'),
        'Multinetwork scans must enumerate scoped sites and bootstrap other shared networks without entering isolated tenants'
    );

    $async_scan_fixture = tempnam(sys_get_temp_dir(), 'qw-async-scan-');
    assert_true(false !== $async_scan_fixture, 'Asynchronous scan fixture must be created');
    $async_scan_output = json_encode([[
        'site_id'   => 7,
        'site_url'  => 'https://tenant.example.test',
        'hook'      => 'async_scan_hook',
        'args'      => [],
        'timestamp' => time() + 30,
        'source'    => 'wp_cron',
    ]]);
    assert_true(false !== file_put_contents(
        $async_scan_fixture,
        '<?php usleep(1000000); fwrite(STDOUT, ' . var_export($async_scan_output, true) . ');'
    ), 'Asynchronous scan fixture must be writable');
    $async_scan_worker = new Worker_Process(__FILE__, 'example.test', __FILE__, $async_scan_fixture);
    set_private_property($async_scan_worker, 'scheduling_horizon', 60);
    \Workerman\Timer::$delays = [];
    \Workerman\Worker::$logs = [];
    $async_scan_started = microtime(true);
    invoke_private($async_scan_worker, 'run_full_rescan', [0]);
    assert_true(microtime(true) - $async_scan_started < 0.5, 'Starting a full-network scan must not block the event loop');
    assert_same(true, private_property($async_scan_worker, 'is_rescanning'), 'An active scanner subprocess must be visible in worker state');
    invoke_private($async_scan_worker, 'run_full_rescan', [0]);
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'skipping overlap'),
        'A periodic tick must not overlap an active full-network scan'
    );
    $async_scan_deadline = microtime(true) + 3;
    while (private_property($async_scan_worker, 'is_rescanning') && microtime(true) < $async_scan_deadline) {
        usleep(20000);
        invoke_private($async_scan_worker, 'poll_processes', [0]);
    }
    assert_same(false, private_property($async_scan_worker, 'is_rescanning'), 'The scanner must finish through non-blocking process polling');
    assert_same(1, count(private_property($async_scan_worker, 'pending_timers')), 'A completed scanner must schedule validated in-horizon jobs');

    assert_true(false !== file_put_contents($async_scan_fixture, '<?php sleep(5); fwrite(STDOUT, "[]");'), 'Timeout and shutdown scan fixture must be writable');
    $timeout_scan_worker = new Worker_Process(__FILE__, 'example.test', __FILE__, $async_scan_fixture);
    set_private_property($timeout_scan_worker, 'scan_timeout', 1);
    \Workerman\Worker::$logs = [];
    invoke_private($timeout_scan_worker, 'run_full_rescan', [0]);
    $active_timeout_scan = private_property($timeout_scan_worker, 'active_scan_process');
    $active_timeout_scan['started'] = time() - 2;
    set_private_property($timeout_scan_worker, 'active_scan_process', $active_timeout_scan);
    invoke_private($timeout_scan_worker, 'poll_processes', [0]);
    assert_same(null, private_property($timeout_scan_worker, 'active_scan_process'), 'An expired scanner must be terminated and reaped');
    assert_same(false, private_property($timeout_scan_worker, 'is_rescanning'), 'An expired scanner must clear the rescan state');
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), '[RESCAN][TIMEOUT]'),
        'An expired scanner must emit a bounded timeout diagnostic'
    );

    $shutdown_scan_worker = new Worker_Process(__FILE__, 'example.test', __FILE__, $async_scan_fixture);
    invoke_private($shutdown_scan_worker, 'run_full_rescan', [0]);
    $shutdown_scan_worker->on_worker_stop();
    assert_same(null, private_property($shutdown_scan_worker, 'active_scan_process'), 'Worker shutdown must terminate and reap the scanner subprocess');
    assert_true(unlink($async_scan_fixture), 'Asynchronous scan fixture must be removed');

    \Workerman\Timer::$delays = [];
    $registry_content_dir = sys_get_temp_dir() . '/qw-regression-content-' . getmypid();
    if (!is_dir($registry_content_dir)) {
        assert_true(mkdir($registry_content_dir, 0777, true), 'Registry fixture directory must be created');
    }
    if (!defined('WP_CONTENT_DIR')) {
        define('WP_CONTENT_DIR', $registry_content_dir);
    }
    assert_true(false !== file_put_contents(WP_CONTENT_DIR . '/site-registry.data.json', json_encode([
        'domain_index' => [
            'example.test' => 7,
        ],
    ])), 'Registry fixture must be writable');

    $isolated_site_1 = Job_Payload::isolated_site_id(49, 1);
    $isolated_site_2 = Job_Payload::isolated_site_id(49, 2);
    $other_network_site_1 = Job_Payload::isolated_site_id(50, 1);
    assert_same(210453397505, $isolated_site_1, 'Isolated queue identity must combine the network and local blog IDs deterministically');
    assert_true($isolated_site_1 !== $isolated_site_2, 'Local blog IDs must not collide inside one isolated network');
    assert_true($isolated_site_1 !== $other_network_site_1, 'Identical local blog IDs must not collide across isolated networks');
    assert_true($isolated_site_1 !== 1, 'Isolated queue identities must not collide with ordinary root blog IDs');

    $isolated_payload = new Job_Payload([
        'site_id'             => $isolated_site_1,
        'isolated_network_id' => 49,
        'local_site_id'       => 1,
        'site_url'            => 'https://isolated.example.test',
        'hook'                => 'isolated_hook',
        'timestamp'           => 2147483647,
    ]);
    assert_true($isolated_payload->routes_to_isolated_network(49), 'Isolated payload metadata must validate against its composite queue identity');
    assert_same(49, json_decode($isolated_payload->to_json(), true)['isolated_network_id'] ?? null, 'Isolated routing metadata must survive queue serialization');
    try {
        new Job_Payload([
            'site_id'             => $isolated_site_1,
            'isolated_network_id' => 50,
            'local_site_id'       => 1,
        ]);
        throw new RuntimeException('Mismatched isolated payload metadata must fail closed');
    } catch (InvalidArgumentException $exception) {
        assert_true(str_contains($exception->getMessage(), 'does not match'), 'Mismatched isolated payload metadata must report its identity failure');
    }

    assert_true(false !== file_put_contents(WP_CONTENT_DIR . '/network-registry.data.json', json_encode([
        'networks' => [
            49 => ['tier' => 'isolated', 'status' => 'active', 'domain' => 'isolated.example.test'],
            50 => ['tier' => 'shared', 'status' => 'active', 'domain' => 'shared.example.test'],
            51 => ['tier' => 'isolated', 'status' => 'inactive', 'domain' => 'inactive.example.test'],
            52 => ['tier' => 'isolated', 'status' => 'active'],
        ],
    ])), 'Network registry fixture must be writable');
    $registry_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    assert_same([49], array_keys(invoke_private($registry_worker, 'isolated_network_entries')), 'Only active, routable isolated network entries may be scanned');
    $dedicated_networks_file = WP_CONTENT_DIR . '/dedicated-network-inventory.json';
    assert_true(false !== file_put_contents($dedicated_networks_file, json_encode([
        'networks' => [
            53 => ['account' => 'tenant53'],
        ],
    ])), 'Dedicated-network inventory fixture must be writable');
    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORKS_FILE=' . $dedicated_networks_file);
    assert_true(false !== file_put_contents(WP_CONTENT_DIR . '/network-registry.data.json', json_encode([
        'networks' => [
            49 => ['tier' => 'isolated', 'status' => 'active', 'domain' => 'isolated.example.test'],
            53 => ['tier' => 'isolated', 'status' => 'active', 'domains' => ['new-isolated.example.test']],
        ],
    ])), 'Updated network registry fixture must be writable');
    assert_same([49], array_keys(invoke_private($registry_worker, 'isolated_network_entries')), 'Dedicated runtimes must be excluded from shared-worker scans');
    assert_true(false !== file_put_contents($dedicated_networks_file, json_encode([
        'networks' => [
            49 => ['account' => 'tenant49'],
        ],
    ])), 'Updated dedicated-network inventory fixture must be writable');
    assert_same([53], array_keys(invoke_private($registry_worker, 'isolated_network_entries')), 'Every full-rescan lookup must re-read dedicated runtime ownership');
    assert_true(false !== file_put_contents($dedicated_networks_file, '{invalid'), 'Invalid dedicated-network inventory fixture must be writable');
    \Workerman\Worker::$logs = [];
    assert_same([], invoke_private($registry_worker, 'isolated_network_entries'), 'Invalid exclusion inventory must fail closed for isolated scans');
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), '[RESCAN][ISOLATED][BLOCKED]'),
        'Invalid exclusion inventory must report that isolated scans are blocked'
    );
    assert_true(false !== file_put_contents($dedicated_networks_file, '{}'), 'Empty object exclusion inventory fixture must be writable');
    try {
        Config::excluded_isolated_network_ids();
        throw new RuntimeException('An inventory object without networks must fail closed');
    } catch (RuntimeException $exception) {
        assert_true(str_contains($exception->getMessage(), 'missing its networks object'), 'An empty inventory object must report its missing networks map');
    }
    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORKS_FILE');
    assert_true(unlink($dedicated_networks_file), 'Dedicated-network inventory fixture must be removed');
    assert_true(false !== file_put_contents(WP_CONTENT_DIR . '/network-registry.data.json', json_encode([
        'networks' => [
            12 => ['tier' => 'isolated', 'status' => 'active', 'domain' => 'isolated.example.test'],
        ],
    ])), 'Final network registry fixture must be writable');

    $isolated_scan_fixture = tempnam(sys_get_temp_dir(), 'qw-isolated-scan-');
    assert_true(false !== $isolated_scan_fixture, 'Isolated scan fixture must be created');
    $mismatched_scan_output = json_encode([[
        'site_id'             => Job_Payload::isolated_site_id(50, 1),
        'isolated_network_id' => 50,
        'local_site_id'       => 1,
        'site_url'            => 'https://wrong-isolated.example.test',
        'hook'                => 'wrong_isolated_hook',
        'timestamp'           => 2147483647,
    ]]);
    assert_true(false !== file_put_contents(
        $isolated_scan_fixture,
        '<?php fwrite(STDOUT, ' . var_export($mismatched_scan_output, true) . ');'
    ), 'Mismatched isolated scan fixture must be writable');
    $isolated_worker = new Worker_Process(__FILE__, 'example.test', __FILE__, $isolated_scan_fixture);
    \Workerman\Worker::$logs = [];
    \Workerman\Timer::$delays = [];
    invoke_private($isolated_worker, 'rescan_isolated_network_jobs', [49, ['domain' => 'isolated.example.test']]);
    assert_same([], \Workerman\Timer::$delays, 'Scanner payloads routed to another isolated network must not be scheduled');
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'did not route to the expected isolated network'),
        'Rejected isolated scanner payloads must identify the route mismatch'
    );

    $valid_scan_output = json_encode([json_decode($isolated_payload->to_json(), true)]);
    assert_true(false !== file_put_contents(
        $isolated_scan_fixture,
        '<?php fwrite(STDOUT, ' . var_export($valid_scan_output, true) . ');'
    ), 'Valid isolated scan fixture must be writable');
    \Workerman\Worker::$logs = [];
    \Workerman\Timer::$delays = [];
    invoke_private($isolated_worker, 'rescan_isolated_network_jobs', [49, ['domain' => 'isolated.example.test']]);
    assert_same(1, count(\Workerman\Timer::$delays), 'Valid isolated scanner payloads must be scheduled');

    $proxy_network_payload = new Job_Payload([
        'site_id'             => Job_Payload::isolated_site_id(12, 1),
        'isolated_network_id' => 12,
        'local_site_id'       => 1,
        'site_url'            => 'https://isolated.example.test',
        'hook'                => 'proxy_network_hook',
        'timestamp'           => 2147483647,
    ]);
    $proxy_scan_output = json_encode([json_decode($proxy_network_payload->to_json(), true)]);
    assert_true(false !== file_put_contents(
        $isolated_scan_fixture,
        '<?php fwrite(STDOUT, ' . var_export($proxy_scan_output, true) . ');'
    ), 'Proxy-network scan fixture must be writable');
    $GLOBALS['test_sites'] = [1, 175];
    $GLOBALS['test_site_network_ids'] = [
        1   => 1,
        175 => 12,
    ];
    $GLOBALS['test_switched_blogs'] = [];
    $GLOBALS['test_crons'] = [];
    \Workerman\Timer::$delays = [];
    $root_scan_worker = new Worker_Process(__FILE__, 'example.test', __FILE__, $isolated_scan_fixture);
    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORK_IDS=12');
    invoke_private($root_scan_worker, 'rescan_all_jobs');
    assert_true(!in_array(175, $GLOBALS['test_switched_blogs'], true), 'Root scanning must skip a dedicated network proxy instead of scanning it through the shared database context');
    assert_same([], \Workerman\Timer::$delays, 'A dedicated network must not run through either the shared root scan or isolated scanner');
    assert_true(false !== file_put_contents(WP_CONTENT_DIR . '/network-registry.data.json', '{invalid'), 'Invalid network registry fixture must be writable');
    $GLOBALS['test_switched_blogs'] = [];
    \Workerman\Worker::$logs = [];
    invoke_private($root_scan_worker, 'rescan_all_jobs');
    assert_true(!in_array(175, $GLOBALS['test_switched_blogs'], true), 'An unavailable registry must fail closed instead of scanning secondary-network proxies through the root context');
    assert_same([], \Workerman\Timer::$delays, 'An unavailable registry must block isolated scanner dispatch');
    assert_true(
        str_contains(implode("\n", \Workerman\Worker::$logs), 'Isolated-network registry is unavailable'),
        'An unavailable registry must report that secondary-network scans are blocked'
    );
    assert_true(false !== file_put_contents(WP_CONTENT_DIR . '/network-registry.data.json', json_encode([
        'networks' => [
            12 => ['tier' => 'isolated', 'status' => 'active', 'domain' => 'isolated.example.test'],
        ],
    ])), 'Restored network registry fixture must be writable');
    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORK_IDS');
    invoke_private($root_scan_worker, 'rescan_all_jobs');
    assert_true(!in_array(175, $GLOBALS['test_switched_blogs'], true), 'Root scanning must skip proxy blog 175 because it belongs to isolated network 12');
    assert_same(1, count(\Workerman\Timer::$delays), 'A shared root full rescan must include non-dedicated isolated scanner results');
    $GLOBALS['test_sites'] = [1];
    $GLOBALS['test_site_network_ids'] = [];
    assert_true(unlink($isolated_scan_fixture), 'Isolated scan fixture must be removed');
    \Workerman\Timer::$delays = [];

    assert_true(
        str_contains($scan_script, "defined('WU_MT_LEGACY_ISOLATED_NETWORK')")
            && str_contains($scan_script, "get_sites(['number' => 0, 'fields' => 'ids'] + Config::RUNNABLE_SITES)")
            && str_contains($scan_script, 'qw_scan_current_site_jobs($scheduling_horizon)'),
        'Isolated scanner bootstrap must validate the routed network and enumerate every tenant-local site'
    );
    assert_true(
        str_contains($executor_entrypoint, 'routes_to_isolated_network($isolated_network_id)')
            && str_contains($executor_entrypoint, "defined('WU_MT_LEGACY_ISOLATED_NETWORK')"),
        'Executor bootstrap must validate isolated queue identities and the routed tenant network'
    );

    $GLOBALS['test_current_blog_id'] = 49;
    $GLOBALS['test_ms_switched'] = true;
    $GLOBALS['test_site_url'] = 'https://mapped.example.test/wp';
    $GLOBALS['test_site_domain'] = 'translate.internal.test';
    $GLOBALS['test_site_path'] = '/translations/';
    $switched_payload = new Job_Payload([
        'hook' => 'switched_site_hook',
        'args' => [],
        'timestamp' => 1710000000,
        'source' => 'action_scheduler',
        'action_id' => 46,
        'group' => 'translate',
    ]);
    assert_same(49, $switched_payload->site_id, 'Payload site ID must follow the switched blog during network scans');
    assert_same(
        'https://translate.internal.test/translations/',
        $switched_payload->site_url,
        'Payload URL must use the wp_blogs domain and path instead of a filtered siteurl during switched-site scans'
    );
    $switched_cron_payload = Job_Payload::from_cron_event((object) [
        'hook'      => 'switched_cron_hook',
        'args'      => [],
        'timestamp' => 1710000000,
        'schedule'  => 'hourly',
    ]);
    assert_same(
        'https://translate.internal.test/translations/',
        $switched_cron_payload->site_url,
        'WP-Cron factory payloads must preserve the canonical switched-site bootstrap URL'
    );
    set_private_static_property(Job_Payload::class, 'site_url_cache', []);
    set_private_static_property(Job_Payload::class, 'domain_mapping_table_cache', []);
    $GLOBALS['test_mapping_table_exists'] = true;
    $GLOBALS['test_mapping_row'] = (object) [
        'domain' => 'translate.example.test',
        'secure' => '1',
    ];
    $mapped_payload = new Job_Payload([
        'hook' => 'mapped_site_hook',
        'timestamp' => 1710000000,
        'source' => 'action_scheduler',
        'action_id' => 47,
    ]);
    assert_same(
        'https://translate.example.test/translations/',
        $mapped_payload->site_url,
        'Payload URL must prefer a uniquely owned active domain mapping'
    );

    // The resident worker never enables the cache, so a mapping change made
    // while it runs reaches the next payload for the same blog.
    $GLOBALS['test_mapping_row'] = (object) ['domain' => 'renamed.example.test', 'secure' => '1'];
    $remapped_payload = new Job_Payload(['hook' => 'remapped_site_hook', 'timestamp' => 1710000000]);
    assert_same(
        'https://renamed.example.test/translations/',
        $remapped_payload->site_url,
        'Without an enabled lookup cache a changed domain mapping must apply immediately'
    );
    Job_Payload::enable_lookup_cache();
    $first_cached_payload = new Job_Payload(['hook' => 'cached_site_hook', 'timestamp' => 1710000000]);
    $GLOBALS['test_mapping_row'] = (object) ['domain' => 'translate.example.test', 'secure' => '1'];
    $second_cached_payload = new Job_Payload(['hook' => 'cached_site_hook', 'timestamp' => 1710000000]);
    assert_same(
        $first_cached_payload->site_url,
        $second_cached_payload->site_url,
        'A scanner-enabled lookup cache must resolve each blog route once per process'
    );
    // The same blog resolves differently when reached directly or through a switch.
    Job_Payload::enable_lookup_cache();
    $GLOBALS['test_mapping_row'] = null;
    $GLOBALS['test_canonical_mapping_conflicts'] = 0;
    $GLOBALS['test_ms_switched'] = false;
    $direct_payload = new Job_Payload(['hook' => 'direct_site_hook', 'timestamp' => 1710000000]);
    $GLOBALS['test_ms_switched'] = true;
    $switched_again = new Job_Payload(['hook' => 'switched_again_hook', 'timestamp' => 1710000000]);
    assert_same(
        'https://translate.internal.test/translations/',
        $switched_again->site_url,
        'A direct lookup of a blog must not be served to a later lookup of the same blog through a switch'
    );
    assert_true($direct_payload->site_url !== $switched_again->site_url, 'Direct and switched routes are cached separately');

    // A failed probe must not be remembered as a missing table or a settled route.
    Job_Payload::enable_lookup_cache();
    $GLOBALS['test_mapping_table_exists'] = false;
    $GLOBALS['wpdb']->last_error = 'MySQL server has gone away';
    $failed_probe_payload = new Job_Payload(['hook' => 'failed_probe_hook', 'timestamp' => 1710000000]);
    $GLOBALS['wpdb']->last_error = '';
    $GLOBALS['test_mapping_table_exists'] = true;
    $GLOBALS['test_mapping_row'] = (object) ['domain' => 'recovered.example.test', 'secure' => '1'];
    $recovered_payload = new Job_Payload(['hook' => 'recovered_probe_hook', 'timestamp' => 1710000000]);
    assert_same(
        'https://recovered.example.test/translations/',
        $recovered_payload->site_url,
        'A failed mapping-table probe must be retried instead of cached as an absent table'
    );
    // A failed mapping SELECT behaves the same: no cached empty or fallback URL.
    Job_Payload::enable_lookup_cache();
    $GLOBALS['test_mapping_row'] = null;
    $GLOBALS['wpdb']->last_error = 'Lost connection to MySQL server during query';
    $failed_select_payload = new Job_Payload(['hook' => 'failed_select_hook', 'timestamp' => 1710000000]);
    $GLOBALS['wpdb']->last_error = '';
    $GLOBALS['test_mapping_row'] = (object) ['domain' => 'reselected.example.test', 'secure' => '1'];
    $reselected_payload = new Job_Payload(['hook' => 'reselected_hook', 'timestamp' => 1710000000]);
    assert_same(
        'https://reselected.example.test/translations/',
        $reselected_payload->site_url,
        'A failed domain-mapping query must not leave a cached route behind'
    );
    $GLOBALS['test_mapping_row'] = null;
    set_private_static_property(Job_Payload::class, 'lookup_cache_enabled', false);
    set_private_static_property(Job_Payload::class, 'lookup_probe_failed', false);

    set_private_static_property(Job_Payload::class, 'site_url_cache', []);
    $GLOBALS['test_mapping_row'] = null;
    $GLOBALS['test_canonical_mapping_conflicts'] = 1;
    $unroutable_payload = new Job_Payload([
        'hook' => 'unroutable_site_hook',
        'timestamp' => 1710000000,
        'source' => 'action_scheduler',
        'action_id' => 48,
    ]);
    assert_same('', $unroutable_payload->site_url, 'A canonical domain mapped to another blog must fail closed');
    \Workerman\Worker::$logs = [];
    invoke_private($worker, 'schedule_timer', [$unroutable_payload]);
    invoke_private($worker, 'schedule_timer', [$unroutable_payload]);
    assert_same(1, count(\Workerman\Worker::$logs), 'An unroutable site must be skipped with one bounded diagnostic');

    $GLOBALS['test_mapping_table_exists'] = false;
    $GLOBALS['test_canonical_mapping_conflicts'] = 0;
    restore_current_blog();
    $GLOBALS['test_site_url'] = 'https://example.test';
    $GLOBALS['test_site_domain'] = 'example.test';
    $GLOBALS['test_site_path'] = '/';

    invoke_private($worker, 'schedule_timer', [new Job_Payload([
        'site_id' => 7,
        'site_url' => 'https://tenant.example.test',
        'hook' => 'due_as_hook',
        'args' => [],
        'timestamp' => time() - 10,
        'source' => 'action_scheduler',
        'action_id' => 45,
        'group' => 'checkout',
    ])]);
    assert_same(0.001, \Workerman\Timer::$delays[0] ?? null, 'Due Action Scheduler payloads must use a positive near-immediate timer delay');

    $executor = new QueueWorker\Job_Executor(1);
    ActionScheduler::$store = new Test_ActionScheduler_Store();
    ActionScheduler::$store->statuses = [
        new InvalidArgumentException('Action is not committed yet'),
        new InvalidArgumentException('Action is not committed yet'),
        ActionScheduler_Store::STATUS_PENDING,
    ];
    assert_same(
        true,
        invoke_private($executor, 'wait_for_action_scheduler_action', [44, 3, 0]),
        'An Action Scheduler row hidden by another request transaction must be retried until it becomes visible'
    );
    assert_same([44, 44, 44], ActionScheduler::$store->action_ids, 'Transaction visibility retries must check the same durable action ID');

    ActionScheduler::$store = new Test_ActionScheduler_Store();
    ActionScheduler::$store->statuses = [ActionScheduler_Store::STATUS_PENDING, ActionScheduler_Store::STATUS_COMPLETE];
    ActionScheduler_QueueRunner::$runner = new ActionScheduler_QueueRunner();
    invoke_private($executor, 'execute_action_scheduler', [['action_id' => 45]]);
    assert_same([45], ActionScheduler_QueueRunner::$runner->processed_action_ids, 'A visible pending Action Scheduler action must run normally');

    ActionScheduler::$store = new Test_ActionScheduler_Store();
    ActionScheduler::$store->statuses = [ActionScheduler_Store::STATUS_PENDING, ActionScheduler_Store::STATUS_FAILED];
    $as_failure = null;
    try {
        invoke_private($executor, 'execute_action_scheduler', [['action_id' => 47]]);
    } catch (RuntimeException $e) {
        $as_failure = $e->getMessage();
    }
    assert_same(
        'Action Scheduler marked the action failed; inspect its action log',
        $as_failure,
        'A callback failure swallowed by the AS runner must reach the worker error log instead of being reported ok'
    );

    ActionScheduler::$store = new Test_ActionScheduler_Store();
    ActionScheduler::$store->statuses = [
        new InvalidArgumentException('Missing action'),
        new InvalidArgumentException('Missing action'),
    ];
    assert_same(
        false,
        invoke_private($executor, 'wait_for_action_scheduler_action', [46, 2, 0]),
        'A still-invisible action must remain pending for the scanner instead of being passed to the queue runner'
    );

    $stale_job = [
        'hook'      => 'stale_one_shot_hook',
        'args'      => ['a' => 1],
        'timestamp' => 400,
        'schedule'  => '',
    ];
    $GLOBALS['test_crons'] = [];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_unscheduled_events'] = [];
    invoke_private($executor, 'execute_wp_cron', [$stale_job]);
    assert_same([], $GLOBALS['test_fired_actions'], 'Stale WP-Cron payloads must not fire callbacks after their cron row is gone');
    assert_same([], $GLOBALS['test_unscheduled_events'], 'Stale WP-Cron payloads must not attempt to unschedule a missing event');

    $fresh_key = md5(serialize(['a' => 1]));
    $fresh_job = [
        'hook'      => 'fresh_one_shot_hook',
        'args'      => ['a' => 1],
        'timestamp' => 500,
        'schedule'  => '',
    ];
    $GLOBALS['test_crons'] = [
        500 => [
            'fresh_one_shot_hook' => [
                $fresh_key => ['schedule' => '', 'args' => ['a' => 1]],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_unscheduled_events'] = [];
    invoke_private($executor, 'execute_wp_cron', [$fresh_job]);
    invoke_private($executor, 'execute_wp_cron', [$fresh_job]);
    assert_same([
        ['hook' => 'fresh_one_shot_hook', 'args' => ['a' => 1]],
    ], $GLOBALS['test_fired_actions'], 'A one-shot WP-Cron payload must fire once and skip duplicate stale executions');
    assert_same([], $GLOBALS['test_crons'], 'A one-shot WP-Cron payload must be removed before firing');

    $malformed_job = [
        'hook'      => 'malformed_one_shot_hook',
        'args'      => [],
        'timestamp' => 600,
        'schedule'  => '',
    ];
    $GLOBALS['test_crons'] = [
        600 => [
            'malformed_one_shot_hook' => [
                'malformed-key' => ['schedule' => '', 'args' => []],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_unscheduled_events'] = [];
    invoke_private($executor, 'execute_wp_cron', [$malformed_job]);
    invoke_private($executor, 'execute_wp_cron', [$malformed_job]);
    assert_same([
        ['hook' => 'malformed_one_shot_hook', 'args' => []],
    ], $GLOBALS['test_fired_actions'], 'Malformed-key WP-Cron payloads must be removed directly and fire once');
    assert_same([], $GLOBALS['test_crons'], 'Malformed-key WP-Cron payloads must be removed from the cron array');

    $recurring_timestamp = time() - 7200;
    // A cron dedupe may retain a later equivalent event that is not the exact
    // timestamp wp_reschedule_event() would calculate from the stale row.
    $recurring_target = $recurring_timestamp + 14400;
    $recurring_key = md5(serialize(['site_id' => 7]));
    $recurring_job = [
        'hook'      => 'duplicate_recurring_hook',
        'args'      => ['site_id' => 7],
        'timestamp' => $recurring_timestamp,
        'schedule'  => 'hourly',
    ];
    $GLOBALS['test_crons'] = [
        $recurring_timestamp => [
            'duplicate_recurring_hook' => [
                $recurring_key => ['schedule' => 'hourly', 'args' => ['site_id' => 7], 'interval' => 3600],
            ],
        ],
        $recurring_target => [
            'duplicate_recurring_hook' => [
                $recurring_key => ['schedule' => 'hourly', 'args' => ['site_id' => 7], 'interval' => 3600],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_unscheduled_events'] = [];
    $GLOBALS['test_rescheduled_events'] = [];
    $GLOBALS['test_reschedule_result'] = true;
    invoke_private($executor, 'execute_wp_cron', [$recurring_job]);
    assert_same([], $GLOBALS['test_fired_actions'], 'A stale recurring duplicate must not replay its callback');
    assert_same([], $GLOBALS['test_rescheduled_events'], 'A stale recurring duplicate must not reschedule when any later equivalent event exists');
    assert_true(!isset($GLOBALS['test_crons'][$recurring_timestamp]), 'A stale recurring duplicate must be removed after its successor is confirmed');
    assert_true(isset($GLOBALS['test_crons'][$recurring_target]['duplicate_recurring_hook'][$recurring_key]), 'The authoritative recurring successor must remain scheduled');

    $orphaned_timestamp = time() - 3600;
    $orphaned_job = [
        'hook'      => 'orphaned_recurring_hook',
        'args'      => ['site_id' => 7],
        'timestamp' => $orphaned_timestamp,
        'schedule'  => 'unavailable_cleanup',
    ];
    $GLOBALS['test_schedules'] = [];
    $GLOBALS['test_crons'] = [
        $orphaned_timestamp => [
            'orphaned_recurring_hook' => [
                $recurring_key => ['schedule' => 'unavailable_cleanup', 'args' => ['site_id' => 7], 'interval' => 3600],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_rescheduled_events'] = [];
    $GLOBALS['test_reschedule_result'] = true;
    try {
        invoke_private($executor, 'execute_wp_cron', [$orphaned_job]);
        throw new RuntimeException('Unavailable recurrences must report their removal');
    } catch (RuntimeException $exception) {
        assert_true(str_contains($exception->getMessage(), 'Removed orphaned cron event'), 'Unavailable recurrences must be reported as orphaned cleanup');
    }
    assert_same([], $GLOBALS['test_fired_actions'], 'An orphaned recurring event must not fire its callback');
    assert_same(1, count($GLOBALS['test_rescheduled_events']), 'An orphaned recurring event must identify the invalid schedule through WordPress');
    assert_same([], $GLOBALS['test_crons'], 'An orphaned recurring event must be removed instead of retrying indefinitely');

    $GLOBALS['test_schedules'] = [
        'unavailable_cleanup' => ['interval' => 3600],
        'hourly'               => ['interval' => 3600],
    ];
    $GLOBALS['test_crons'] = [
        $orphaned_timestamp => [
            'orphaned_recurring_hook' => [
                $recurring_key => ['schedule' => 'unavailable_cleanup', 'args' => ['site_id' => 7], 'interval' => 3600],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_rescheduled_events'] = [];
    invoke_private($executor, 'execute_wp_cron', [$orphaned_job]);
    assert_same([
        ['hook' => 'orphaned_recurring_hook', 'args' => ['site_id' => 7]],
    ], $GLOBALS['test_fired_actions'], 'A recurring event must resume normal execution after its provider returns');
    assert_same([], $GLOBALS['test_crons'], 'A recovered recurring event must remove its executed row after rescheduling');

    $failure_timestamp = time() - 1800;
    $failure_job = [
        'hook'      => 'failing_recurring_hook',
        'args'      => [],
        'timestamp' => $failure_timestamp,
        'schedule'  => 'hourly',
    ];
    $GLOBALS['test_crons'] = [
        $failure_timestamp => [
            'failing_recurring_hook' => [
                md5(serialize([])) => ['schedule' => 'hourly', 'args' => [], 'interval' => 3600],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_reschedule_result'] = false;
    try {
        invoke_private($executor, 'execute_wp_cron', [$failure_job]);
        throw new RuntimeException('Non-invalid-schedule rescheduling failures must remain visible');
    } catch (RuntimeException $exception) {
        assert_true(str_contains($exception->getMessage(), 'Failed to reschedule cron event'), 'Non-invalid-schedule rescheduling failures must remain visible');
    }
    assert_same([], $GLOBALS['test_fired_actions'], 'A recurring event with a transient rescheduling failure must not fire its callback');
    assert_true(isset($GLOBALS['test_crons'][$failure_timestamp]['failing_recurring_hook']), 'A recurring event with a transient rescheduling failure must remain available for retry');
    $GLOBALS['test_reschedule_result'] = true;

    $malformed_successor_key = 'malformed-successor-key';
    $GLOBALS['test_crons'] = [
        $recurring_timestamp => [
            'duplicate_recurring_malformed_successor_hook' => [
                $recurring_key => ['schedule' => 'hourly', 'args' => ['site_id' => 7], 'interval' => 3600],
            ],
        ],
        $recurring_target => [
            'duplicate_recurring_malformed_successor_hook' => [
                $malformed_successor_key => ['schedule' => 'hourly', 'args' => ['site_id' => 7], 'interval' => 3600],
            ],
        ],
    ];
    $GLOBALS['test_fired_actions'] = [];
    $GLOBALS['test_rescheduled_events'] = [];
    invoke_private($executor, 'execute_wp_cron', [[
        'hook'      => 'duplicate_recurring_malformed_successor_hook',
        'args'      => ['site_id' => 7],
        'timestamp' => $recurring_timestamp,
        'schedule'  => 'hourly',
    ]]);
    assert_same([], $GLOBALS['test_fired_actions'], 'A stale recurring duplicate must not fire while normalizing a malformed successor key');
    assert_same([], $GLOBALS['test_rescheduled_events'], 'A stale recurring duplicate must not reschedule when its successor key is malformed');
    assert_true(!isset($GLOBALS['test_crons'][$recurring_timestamp]), 'A stale recurring duplicate must be removed after its malformed successor is normalized');
    assert_true(isset($GLOBALS['test_crons'][$recurring_target]['duplicate_recurring_malformed_successor_hook'][$recurring_key]), 'A malformed recurring successor key must be repaired to WordPress canonical form');
    assert_true(!isset($GLOBALS['test_crons'][$recurring_target]['duplicate_recurring_malformed_successor_hook'][$malformed_successor_key]), 'The malformed recurring successor key must be removed after repair');

    putenv('QUEUE_WORKER_SCHEDULING_HORIZON');
    putenv('QUEUE_WORKER_RESCAN_INTERVAL');
    assert_same(3600, Config::scheduling_horizon(), 'Scheduling horizon must default to one hour');
    putenv('QUEUE_WORKER_SCHEDULING_HORIZON=12');
    assert_same(60, Config::scheduling_horizon(), 'Scheduling horizon must not be shorter than the rescan interval');
    putenv('QUEUE_WORKER_RESCAN_INTERVAL=10');
    assert_same(12, Config::scheduling_horizon(), 'Scheduling horizon must remain configurable above the rescan interval');
    putenv('QUEUE_WORKER_SCAN_TIMEOUT');
    assert_same(300, Config::scan_timeout(), 'Full-network scan timeout must default to five minutes');
    putenv('QUEUE_WORKER_SCAN_TIMEOUT=0');
    assert_same(1, Config::scan_timeout(), 'Full-network scan timeout must be clamped to at least one second');
    putenv('QUEUE_WORKER_SCAN_TIMEOUT');
    putenv('QUEUE_WORKER_RESCAN_INTERVAL');
    putenv('QUEUE_WORKER_SCHEDULING_HORIZON=2147483647');

    putenv('QUEUE_WORKER_AS_RESCAN_INTERVAL');
    assert_same(5, Config::action_scheduler_rescan_interval(), 'AS rescan interval must default to five seconds');
    putenv('QUEUE_WORKER_AS_RESCAN_INTERVAL=12');
    assert_same(12, Config::action_scheduler_rescan_interval(), 'AS rescan interval must be configurable');
    putenv('QUEUE_WORKER_AS_RESCAN_INTERVAL=0');
    assert_same(1, Config::action_scheduler_rescan_interval(), 'AS rescan interval must be clamped to at least one second');

    putenv('QUEUE_WORKER_RUNTIME_DIR=/tmp/queue-worker-runtime');
    assert_same('/tmp/queue-worker-runtime', Config::runtime_dir(), 'Workerman runtime directory must be configurable');
    putenv('QUEUE_WORKER_RUNTIME_DIR');

    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORK_IDS=53, 49,53');
    assert_same([49, 53], Config::excluded_isolated_network_ids(), 'Explicit isolated-network exclusions must be normalized and sorted');
    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORK_IDS=53,invalid');
    try {
        Config::excluded_isolated_network_ids();
        throw new RuntimeException('Invalid explicit isolated-network exclusions must fail closed');
    } catch (RuntimeException $exception) {
        assert_true(str_contains($exception->getMessage(), 'invalid network ID'), 'Invalid explicit exclusions must report their validation failure');
    }
    putenv('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORK_IDS');
    assert_true(
        str_contains($scan_script, 'Config::excluded_isolated_network_ids()')
            && str_contains($scan_script, 'qw_scan_isolated_network_entries(false, true)')
            && str_contains($scan_script, '$network_id !== $current_network_id'),
        'The standalone full-network scanner must exclude dedicated scans while retaining proxy skip metadata'
    );

    assert_true(Cron_Event_Filter::should_bypass('wp_update_plugins'), 'Bypass hook must be skipped by shared cron filter');
    assert_true(Cron_Event_Filter::should_bypass('action_scheduler_run_queue'), 'Action Scheduler queue runner must be skipped by shared cron filter');
    assert_true(!Cron_Event_Filter::should_bypass('custom_hook'), 'Custom hooks must not be bypassed by shared cron filter');
    putenv('QUEUE_WORKER_BYPASS_CRON_HOOKS=custom_hook, extra_hook');
    assert_true(Cron_Event_Filter::should_bypass('wp_update_plugins'), 'Default bypass hooks must remain active when custom hooks are configured');
    assert_true(Cron_Event_Filter::should_bypass('custom_hook'), 'Configured bypass hook must be skipped by shared cron filter');
    assert_true(Cron_Event_Filter::should_bypass('extra_hook'), 'Comma-separated bypass hooks must be normalized');
    putenv('QUEUE_WORKER_BYPASS_CRON_HOOKS');
    putenv('QUEUE_WORKER_MANAGED_CRON_HOOKS=wp_version_check, wp_update_plugins, wp_update_themes');
    assert_true(!Cron_Event_Filter::should_bypass('wp_version_check'), 'Managed core update hook must not be bypassed');
    assert_true(!Cron_Event_Filter::should_bypass('wp_update_plugins'), 'Managed plugin update hook must not be bypassed');
    assert_true(!Cron_Event_Filter::should_bypass('wp_update_themes'), 'Managed theme update hook must not be bypassed');
    assert_true(Cron_Event_Filter::should_bypass('action_scheduler_run_queue'), 'Unmanaged default bypass hooks must remain active');
    putenv('QUEUE_WORKER_MANAGED_CRON_HOOKS');

    Cron_Interceptor::register();
    assert_same([], $GLOBALS['test_actions'], 'Cron interceptor must register schedule_event as a filter, not an action');
    assert_same('schedule_event', $GLOBALS['test_filters'][0]['hook'] ?? '', 'Cron interceptor must hook schedule_event');
    assert_same([Cron_Interceptor::class, 'on_schedule_event'], $GLOBALS['test_filters'][0]['callback'] ?? null, 'Cron interceptor must register its event callback');
    $event = (object) ['hook' => 'wp_update_plugins'];
    assert_same($event, Cron_Interceptor::on_schedule_event($event), 'Cron interceptor filter must return the event unchanged');
    assert_same(null, Cron_Interceptor::on_schedule_event(null), 'Cron interceptor filter must preserve invalid event values');

    assert_same(
        Cron_Event_Filter::signature('custom_hook', ['schedule' => 'hourly', 'args' => ['a' => 1]], 100),
        Cron_Event_Filter::signature('custom_hook', ['schedule' => 'hourly', 'args' => ['a' => 1]], 200),
        'Recurring cron duplicates must collapse across timestamps for the same hook, schedule, and args'
    );

    $GLOBALS['test_crons'] = [
        100 => [
            'wp_update_plugins' => [
                'ignored' => ['schedule' => 'hourly', 'args' => []],
            ],
            'custom_hook' => [
                'first' => ['schedule' => 'hourly', 'args' => ['a' => 1]],
            ],
        ],
        200 => [
            'custom_hook' => [
                'duplicate' => ['schedule' => 'hourly', 'args' => ['a' => 1]],
            ],
        ],
    ];
    $scan_worker = new Worker_Process(__FILE__, 'example.test', __FILE__);
    invoke_private($scan_worker, 'rescan_all_jobs');
    $pending = private_property($scan_worker, 'pending_timers');
    assert_same(1, count($pending), 'Worker scan must skip bypass hooks and collapse duplicate cron signatures');
    $scheduled_payload = private_property($scan_worker, 'pending_timers') ? array_key_first($pending) : '';
    assert_true(str_contains($scheduled_payload, 'custom_hook'), 'Worker scan must schedule the non-bypassed hook');

    $GLOBALS['test_crons'] = [
        300 => [
            'recurring_hook' => [
                'first' => ['schedule' => 'hourly', 'args' => ['a' => 1]],
            ],
            'one_shot_hook' => [
                'one' => ['schedule' => '', 'args' => ['a' => 1]],
            ],
        ],
        100 => [
            'recurring_hook' => [
                'earliest' => ['schedule' => 'hourly', 'args' => ['a' => 1]],
            ],
        ],
        200 => [
            'recurring_hook' => [
                'middle' => ['schedule' => 'hourly', 'args' => ['a' => 1]],
                'different_args' => ['schedule' => 'hourly', 'args' => ['a' => 2]],
            ],
            'one_shot_hook' => [
                'two' => ['schedule' => '', 'args' => ['a' => 1]],
            ],
        ],
    ];
    $duplicate_crons = $GLOBALS['test_crons'];
    $cli = new QueueWorker\CLI_Commands();
    $dedupe_doc = (new ReflectionMethod($cli, 'dedupe_cron'))->getDocComment();
    assert_true(is_string($dedupe_doc), 'Dedupe command must have a WP-CLI docblock');
    assert_true(str_contains($dedupe_doc, '[--dry-run]'), 'Dedupe dry-run flag must use optional WP-CLI synopsis syntax');
    assert_true(str_contains($dedupe_doc, '[--apply]'), 'Dedupe apply flag must use optional WP-CLI synopsis syntax');
    assert_true(!preg_match('/^\s*\*\s+--(?:dry-run|apply)\s*$/m', $dedupe_doc), 'Dedupe flags must not use bare WP-CLI synopsis syntax');

    $GLOBALS['test_crons'] = [
        100 => [
            'single_recurring_hook' => [
                'only' => ['schedule' => 'hourly', 'args' => []],
            ],
        ],
    ];
    assert_same(
        ['groups' => 0, 'retained' => 0, 'removed' => 0, 'rows' => []],
        invoke_private($cli, 'cron_dedupe_site_report', [1, true]),
        'Apply must not write unchanged cron arrays when no duplicates exist'
    );

    $GLOBALS['test_crons'] = $duplicate_crons;
    $canonical_recurring_key = md5(serialize(['a' => 1]));
    $groups = invoke_private($cli, 'cron_duplicate_groups', [$GLOBALS['test_crons']]);
    $duplicate_groups = array_values(array_filter($groups, static function (array $group): bool {
        return count($group['events']) > 1;
    }));
    assert_same(1, count($duplicate_groups), 'Only recurring events with identical hook, schedule, and args should be duplicate groups');
    assert_same('recurring_hook', $duplicate_groups[0]['hook'], 'Duplicate group must preserve the hook');
    assert_same(100, $duplicate_groups[0]['events'][0]['timestamp'], 'Earliest duplicate timestamp must sort first');
    assert_same(200, $duplicate_groups[0]['events'][1]['timestamp'], 'Middle duplicate timestamps must remain sorted');
    assert_same(300, $duplicate_groups[0]['events'][2]['timestamp'], 'Latest duplicate timestamp must be sorted last');

    $GLOBALS['test_unscheduled_events'] = [];
    $dry_report = invoke_private($cli, 'cron_dedupe_site_report', [1, false]);
    assert_same(1, $dry_report['groups'], 'Dry-run must report one duplicate recurring group');
    assert_same(1, $dry_report['retained'], 'Dry-run must retain one event per duplicate group');
    assert_same(2, $dry_report['removed'], 'Dry-run must count all non-retained duplicate events as removable');
    assert_same(300, $dry_report['rows'][0]['retained_timestamp'], 'When all duplicate events are overdue, dedupe must retain the newest occurrence');
    assert_same([], $GLOBALS['test_unscheduled_events'], 'Dry-run must not unschedule events');

    $apply_report = invoke_private($cli, 'cron_dedupe_site_report', [1, true]);
    assert_same(2, $apply_report['removed'], 'Apply must count removed duplicate events');
    assert_true(
        !isset($GLOBALS['test_crons'][100]['recurring_hook']) && !isset($GLOBALS['test_crons'][200]['recurring_hook']['middle']),
        'Apply must remove malformed-key duplicate rows directly'
    );
    assert_true(isset($GLOBALS['test_crons'][300]['recurring_hook'][$canonical_recurring_key]), 'Apply must retain the newest overdue recurring event under its canonical WordPress key');
    assert_true(!isset($GLOBALS['test_crons'][300]['recurring_hook']['first']), 'Apply must remove the retained event malformed key after canonicalizing it');

    assert_same(
        2,
        invoke_private($cli, 'cron_dedupe_retained_event_index', [[
            ['timestamp' => time() - 3600],
            ['timestamp' => time() + 300],
            ['timestamp' => time() + 3600],
        ]]),
        'Dedupe must retain the newest recurring event when future duplicates exist'
    );

    $GLOBALS['wpdb']->queries = [];
    $GLOBALS['wpdb']->query_results = [10000, 10000, 23];
    assert_same(20023, Job_Log::cleanup(7), 'Job log cleanup must report rows deleted across every batch');
    assert_same(3, count($GLOBALS['wpdb']->queries), 'Job log cleanup must continue until a partial batch is deleted');
    foreach ($GLOBALS['wpdb']->queries as $cleanup_query) {
        assert_true(str_contains($cleanup_query, 'ORDER BY completed_at ASC'), 'Job log cleanup must delete the oldest rows first');
        assert_true(str_contains($cleanup_query, 'LIMIT 10000'), 'Job log cleanup must bound each delete statement');
    }

    assert_same(false, Socket_Client::filter_wp_cron_status_override(false), 'Cron health override must preserve a prior non-null decision');
    putenv('QUEUE_WORKER_SOCKET_PATH=' . sys_get_temp_dir() . '/qw-missing-socket-' . getmypid());
    assert_same(null, Socket_Client::filter_wp_cron_status_override(null), 'Cron health override must retain the null sentinel when no worker is available');
    if (function_exists('pcntl_fork')) {
        $status_socket = sys_get_temp_dir() . '/qw-status-' . getmypid() . '.sock';
        @unlink($status_socket);
        $status_server = stream_socket_server('unix://' . $status_socket, $status_errno, $status_error);
        assert_true(is_resource($status_server), 'Cron health status fixture must create a Unix socket: ' . $status_error);
        $status_pid = pcntl_fork();
        assert_true($status_pid >= 0, 'Cron health status fixture must fork');
        if ($status_pid === 0) {
            $status_connection = stream_socket_accept($status_server, 2);
            if (is_resource($status_connection)) {
                fgets($status_connection);
                fwrite($status_connection, json_encode(['ready' => true]) . "\n");
                fclose($status_connection);
            }
            fclose($status_server);
            exit(0);
        }
        fclose($status_server);
        putenv('QUEUE_WORKER_SOCKET_PATH=' . $status_socket);
        assert_same(true, Socket_Client::filter_wp_cron_status_override(null), 'A ready Socket_Client worker must report intentional external cron as healthy');
        pcntl_waitpid($status_pid, $status_result);
        assert_true(unlink($status_socket), 'Cron health status fixture socket must be removed');
    }
    putenv('QUEUE_WORKER_SOCKET_PATH');

    define('WU_MT_LEGACY_ISOLATED_NETWORK', 49);
    $GLOBALS['test_current_blog_id'] = 2;
    $live_isolated_payload = Job_Payload::from_cron_event((object) [
        'hook'      => 'live_isolated_hook',
        'args'      => [],
        'timestamp' => 2147483647,
        'schedule'  => '',
    ]);
    assert_same(Job_Payload::isolated_site_id(49, 2), $live_isolated_payload->site_id, 'Live request interception must use the collision-safe isolated queue identity');
    assert_same(49, $live_isolated_payload->isolated_network_id, 'Live request payloads must carry their isolated network route');
    assert_same(2, $live_isolated_payload->local_site_id, 'Live request payloads must carry their tenant-local blog route');

    echo "Regression tests passed.\n";
}
