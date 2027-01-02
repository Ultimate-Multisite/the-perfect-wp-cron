<?php

namespace QueueWorker;

class Config
{
    /**
     * get_sites() filter for sites that can run jobs.
     *
     * WordPress stops in ms_site_check() on archived, spam and deleted sites,
     * after `init` has fired. Their jobs can never run, but each attempt loads
     * the site's plugins, which may then schedule more jobs.
     */
    public const RUNNABLE_SITES = ['archived' => 0, 'spam' => 0, 'deleted' => 0];

    private const DEFAULT_BYPASS_CRON_HOOKS = [
        'wp_version_check',
        'wp_update_plugins',
        'wp_update_themes',
        'action_scheduler_run_queue',
        'action_scheduler_run_cleanup',
    ];

    public static function socket_path(): string
    {
        return self::get('QUEUE_WORKER_SOCKET_PATH', '/tmp/the-perfect-wp-cron.sock');
    }

    public static function runtime_dir(): string
    {
        return trim((string) self::get('QUEUE_WORKER_RUNTIME_DIR', ''));
    }

    public static function worker_count(): int
    {
        return (int) self::get('QUEUE_WORKER_COUNT', 2);
    }

    public static function max_concurrent(): int
    {
        return (int) self::get('QUEUE_WORKER_MAX_CONCURRENT', 1);
    }

    public static function action_scheduler_max_concurrent(): int
    {
        return (int) self::get('QUEUE_WORKER_AS_MAX_CONCURRENT', 1);
    }

    public static function action_scheduler_max_batch_size(): int
    {
        return (int) self::get('QUEUE_WORKER_AS_MAX_BATCH_SIZE', 10);
    }

    public static function action_scheduler_lanes(): array
    {
        $value = self::get('QUEUE_WORKER_AS_LANES', []);
        if (is_string($value)) {
            if (trim($value) === '') {
                return [];
            }
            $value = json_decode($value, true);
        }

        if (!is_array($value)) {
            return [];
        }

        $normalized = [];
        foreach ($value as $lane) {
            if (!is_array($lane) || empty($lane['name'])) {
                continue;
            }

            $normalized[] = [
                'name'           => self::sanitize_lane_name((string) $lane['name'], 'action_scheduler'),
                'sites'          => self::normalize_int_list($lane['sites'] ?? $lane['site_ids'] ?? []),
                'groups'         => self::normalize_string_list($lane['groups'] ?? []),
                'hooks'          => self::normalize_string_list($lane['hooks'] ?? []),
                'max_concurrent' => max(1, (int) ($lane['max_concurrent'] ?? self::action_scheduler_max_concurrent())),
                'max_batch_size' => max(1, (int) ($lane['max_batch_size'] ?? self::action_scheduler_max_batch_size())),
            ];
        }

        return $normalized;
    }

    public static function cron_max_concurrent(): int
    {
        return (int) self::get('QUEUE_WORKER_CRON_MAX_CONCURRENT', self::max_concurrent());
    }

    public static function cron_max_batch_size(): int
    {
        return (int) self::get('QUEUE_WORKER_CRON_MAX_BATCH_SIZE', self::max_batch_size());
    }

    public static function cron_lanes(): array
    {
        $value = self::get('QUEUE_WORKER_CRON_LANES', []);
        if (is_string($value)) {
            if (trim($value) === '') {
                return [];
            }
            $value = json_decode($value, true);
        }

        if (!is_array($value)) {
            return [];
        }

        $normalized = [];
        foreach ($value as $lane) {
            if (!is_array($lane) || empty($lane['name'])) {
                continue;
            }

            $normalized[] = [
                'name'           => self::sanitize_lane_name((string) $lane['name'], 'wp_cron'),
                'sites'          => self::normalize_int_list($lane['sites'] ?? $lane['site_ids'] ?? []),
                'hooks'          => self::normalize_string_list($lane['hooks'] ?? []),
                'max_concurrent' => max(1, (int) ($lane['max_concurrent'] ?? self::cron_max_concurrent())),
                'max_batch_size' => max(1, (int) ($lane['max_batch_size'] ?? self::cron_max_batch_size())),
            ];
        }

        return $normalized;
    }

    public static function urgent_hooks(): array
    {
        return self::normalize_string_list(self::get('QUEUE_WORKER_URGENT_HOOKS', []));
    }

    public static function low_priority_hooks(): array
    {
        return self::normalize_string_list(self::get('QUEUE_WORKER_LOW_PRIORITY_HOOKS', []));
    }

    public static function bypass_cron_hooks(): array
    {
        $bypassed = array_values(array_unique(array_merge(
            self::DEFAULT_BYPASS_CRON_HOOKS,
            self::normalize_string_list(self::get('QUEUE_WORKER_BYPASS_CRON_HOOKS', []))
        )));

        $managed = self::normalize_string_list(self::get('QUEUE_WORKER_MANAGED_CRON_HOOKS', []));

        return array_values(array_diff($bypassed, $managed));
    }

    public static function max_batch_size(): int
    {
        return (int) self::get('QUEUE_WORKER_MAX_BATCH_SIZE', 50);
    }

    public static function job_timeout(): int
    {
        return (int) self::get('QUEUE_WORKER_JOB_TIMEOUT', 300);
    }

    public static function batch_timeout(): int
    {
        return (int) self::get('QUEUE_WORKER_BATCH_TIMEOUT', 3600);
    }

    public static function rescan_interval(): int
    {
        return (int) self::get('QUEUE_WORKER_RESCAN_INTERVAL', 60);
    }

    public static function scheduling_horizon(): int
    {
        return max(1, self::rescan_interval(), (int) self::get('QUEUE_WORKER_SCHEDULING_HORIZON', 3600));
    }

    /**
     * Maximum stable per-site/hook delay (seconds) for recurring maintenance jobs; 0 disables.
     */
    public static function schedule_jitter(): int
    {
        return max(0, min(3600, (int) self::get('QUEUE_WORKER_SCHEDULE_JITTER', 0)));
    }

    /**
     * Per-site slot grid (seconds) for coalescing recurring low-priority jobs; 0 disables.
     */
    public static function coalesce_window(): int
    {
        return max(0, min(3600, (int) self::get('QUEUE_WORKER_COALESCE_WINDOW', 0)));
    }

    /**
     * Hook names or fnmatch patterns never delayed by coalescing.
     *
     * @return list<string>
     */
    public static function coalesce_exempt_hooks(): array
    {
        return self::normalize_string_list(self::get('QUEUE_WORKER_COALESCE_EXEMPT_HOOKS', []));
    }

    public static function scan_timeout(): int
    {
        return max(1, (int) self::get('QUEUE_WORKER_SCAN_TIMEOUT', 300));
    }

    public static function action_scheduler_rescan_interval(): int
    {
        return max(1, (int) self::get('QUEUE_WORKER_AS_RESCAN_INTERVAL', 5));
    }

    public static function action_scheduler_cleanup_idle_interval(): int
    {
        return max(300, (int) self::get('QUEUE_WORKER_AS_CLEANUP_IDLE_INTERVAL', 21600));
    }

    /**
     * Isolated networks owned by dedicated workers must not also be scanned by
     * the shared worker. The optional inventory file is re-read for every scan
     * so newly provisioned runtimes do not require a shared-worker restart.
     *
     * The file may be a JSON array of network IDs or an object containing a
     * "networks" object keyed by network ID.
     *
     * @return array<int>
     */
    public static function excluded_isolated_network_ids(): array
    {
        $configured_ids = self::get('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORK_IDS', []);
        if (is_string($configured_ids)) {
            $configured_ids = trim($configured_ids) === '' ? [] : explode(',', $configured_ids);
        }
        if (!is_array($configured_ids)) {
            throw new \RuntimeException('Dedicated-network exclusions must be a list of network IDs');
        }
        $network_ids = self::strict_network_ids($configured_ids);
        $path = trim((string) self::get('QUEUE_WORKER_EXCLUDED_ISOLATED_NETWORKS_FILE', ''));
        if ($path === '') {
            sort($network_ids, SORT_NUMERIC);
            return $network_ids;
        }

        if (!is_file($path) || !is_readable($path)) {
            throw new \RuntimeException('Dedicated-network inventory is unavailable');
        }

        $size = filesize($path);
        if ($size === false || $size > 16777216) {
            throw new \RuntimeException('Dedicated-network inventory has an invalid size');
        }

        $contents = file_get_contents($path);
        if ($contents === false) {
            throw new \RuntimeException('Dedicated-network inventory could not be read');
        }

        try {
            $data = json_decode($contents, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw new \RuntimeException('Dedicated-network inventory is invalid JSON', 0, $e);
        }

        if (!is_array($data)) {
            throw new \RuntimeException('Dedicated-network inventory must be a JSON array or object');
        }

        if (str_starts_with(ltrim($contents), '[')) {
            if (!array_is_list($data)) {
                throw new \RuntimeException('Dedicated-network inventory ID list is invalid');
            }
            $file_ids = $data;
        } else {
            if (!isset($data['networks']) || !is_array($data['networks'])) {
                throw new \RuntimeException('Dedicated-network inventory is missing its networks object');
            }
            $file_ids = array_keys($data['networks']);
        }

        $network_ids = array_values(array_unique(array_merge(
            $network_ids,
            self::strict_network_ids($file_ids)
        )));
        sort($network_ids, SORT_NUMERIC);
        return $network_ids;
    }

    public static function memory_limit(): int
    {
        return (int) self::get('QUEUE_WORKER_MEMORY_LIMIT', 200);
    }

    public static function uptime_limit(): int
    {
        return (int) self::get('QUEUE_WORKER_UPTIME_LIMIT', 3600);
    }

    public static function log_file(): string
    {
        $value = self::get('QUEUE_WORKER_LOG_FILE', '');
        if ($value !== '') {
            return $value;
        }
        // Auto-detect: Workerman default log location
        if (defined('ABSPATH')) {
            $dir = WP_CONTENT_DIR . '/logs';
            if (is_dir($dir) && is_writable($dir)) {
                return $dir . '/the-perfect-wp-cron.log';
            }
        }
        return '/var/log/the-perfect-wp-cron.log';
    }

    public static function log_retention(): int
    {
        return (int) self::get('QUEUE_WORKER_LOG_RETENTION', 7);
    }

    public static function cli_opcache_enabled(): bool
    {
        return in_array(strtolower((string) self::get('QUEUE_WORKER_CLI_OPCACHE', '0')), ['1', 'true', 'on', 'yes'], true);
    }

    public static function cli_opcache_dir(): string
    {
        $dir = trim((string) self::get('QUEUE_WORKER_OPCACHE_DIR', ''));
        if ($dir !== '') {
            return rtrim($dir, '/');
        }
        $base = self::runtime_dir() !== '' ? self::runtime_dir() : sys_get_temp_dir();
        return rtrim($base, '/') . '/opcache';
    }

    public static function cli_opcache_max_age_days(): int
    {
        return max(1, (int) self::get('QUEUE_WORKER_OPCACHE_MAX_AGE_DAYS', 7));
    }

    /** @return string[] PHP CLI arguments, or [] when disabled or unsafe. */
    public static function cli_opcache_args(): array
    {
        if (!self::cli_opcache_enabled() || !extension_loaded('Zend OPcache')) {
            return [];
        }
        $dir = self::cli_opcache_dir();
        // Compiled code is executed, so the directory must be private to this UID.
        if (is_link($dir) || (!is_dir($dir) && !@mkdir($dir, 0700, true) && !is_dir($dir))) {
            return [];
        }
        if (!function_exists('posix_geteuid') || fileowner($dir) !== posix_geteuid() || !is_writable($dir)) {
            return [];
        }
        @chmod($dir, 0700);
        // Each job is one short process, so skip the shared memory segment it would set up.
        return ['-d', 'opcache.enable_cli=1', '-d', 'opcache.file_cache=' . $dir, '-d', 'opcache.file_cache_only=1'];
    }

    /**
     * PHP CLI arguments that give a child process this process's opcache file cache.
     *
     * PHP does not pass -d settings on, so without these every nested scanner compiles
     * WordPress again. The directory was already validated when this process started.
     *
     * @return string[]
     */
    public static function inherited_cli_opcache_args(): array
    {
        $dir = (string) ini_get('opcache.file_cache');
        if ($dir === '' || !filter_var(ini_get('opcache.enable_cli'), FILTER_VALIDATE_BOOL)) {
            return [];
        }
        $args = ['-d', 'opcache.enable_cli=1', '-d', 'opcache.file_cache=' . $dir];
        if (filter_var(ini_get('opcache.file_cache_only'), FILTER_VALIDATE_BOOL)) {
            array_push($args, '-d', 'opcache.file_cache_only=1');
        }
        return $args;
    }

    /** Delete aged *.bin cache files (capped per pass); returns the number removed. */
    public static function prune_cli_opcache(int $limit = 5000): int
    {
        $dir = self::cli_opcache_dir();
        if (!self::cli_opcache_enabled() || is_link($dir) || !is_dir($dir)) {
            return 0;
        }
        if (!function_exists('posix_geteuid') || fileowner($dir) !== posix_geteuid()) {
            return 0;
        }
        $cutoff  = time() - self::cli_opcache_max_age_days() * 86400;
        $removed = 0;
        $seen    = 0;
        try {
            $it = new \RecursiveIteratorIterator(
                new \RecursiveDirectoryIterator($dir, \FilesystemIterator::SKIP_DOTS)
            );
            foreach ($it as $file) {
                if (++$seen > $limit) {
                    break;
                }
                if ($file->isLink() || !$file->isFile() || $file->getExtension() !== 'bin') {
                    continue;
                }
                if ($file->getMTime() < $cutoff && @unlink($file->getPathname())) {
                    $removed++;
                }
            }
        } catch (\Throwable $e) {
            return $removed;
        }
        return $removed;
    }

    /**
     * Remove cache entries whose source path no longer exists, and stale system-id trees.
     *
     * The opcache file cache mirrors absolute paths: <dir>/<system-id>/<abs path>[.bin].
     * Returns the number of filesystem entries removed.
     */
    public static function prune_cli_opcache_orphans(): int
    {
        $dir = self::cli_opcache_dir();
        if (!self::cli_opcache_enabled() || is_link($dir) || !is_dir($dir)) {
            return 0;
        }
        if (!function_exists('posix_geteuid') || fileowner($dir) !== posix_geteuid()) {
            return 0;
        }
        $systems = [];
        foreach (@scandir($dir) ?: [] as $name) {
            $path = $dir . '/' . $name;
            if ($name === '.' || $name === '..' || is_link($path) || !is_dir($path)) {
                continue;
            }
            $systems[$name] = (int) @filemtime($path);
        }
        if ($systems === []) {
            return 0;
        }
        arsort($systems);
        $current = (string) array_key_first($systems);
        $cutoff  = time() - self::cli_opcache_max_age_days() * 86400;
        $removed = 0;
        foreach ($systems as $name => $mtime) {
            $path = $dir . '/' . $name;
            if ((string) $name !== $current && $mtime < $cutoff) {
                $removed += self::remove_tree($path);
                continue;
            }
            $removed += self::prune_orphans_in($path, '');
        }
        return $removed;
    }

    /** Walk a mirrored cache directory; $rel is the mirrored absolute path ('' = filesystem root). */
    private static function prune_orphans_in(string $cache_path, string $rel): int
    {
        $removed = 0;
        foreach (@scandir($cache_path) ?: [] as $name) {
            if ($name === '.' || $name === '..') {
                continue;
            }
            $entry = $cache_path . '/' . $name;
            if (is_link($entry)) {
                $removed += @unlink($entry) ? 1 : 0;
                continue;
            }
            if (is_dir($entry)) {
                $source = $rel . '/' . $name;
                if (!file_exists($source)) {
                    $removed += self::remove_tree($entry);
                } else {
                    $removed += self::prune_orphans_in($entry, $source);
                }
                continue;
            }
            if (str_ends_with($name, '.bin')) {
                $source = $rel . '/' . substr($name, 0, -4);
                if (!file_exists($source) && @unlink($entry)) {
                    $removed++;
                }
            }
        }
        return $removed;
    }

    /** Recursively delete a directory without following symlinks; returns entries removed. */
    private static function remove_tree(string $path): int
    {
        if (is_link($path) || !is_dir($path)) {
            return @unlink($path) ? 1 : 0;
        }
        $removed = 0;
        foreach (@scandir($path) ?: [] as $name) {
            if ($name !== '.' && $name !== '..') {
                $removed += self::remove_tree($path . '/' . $name);
            }
        }
        return $removed + (@rmdir($path) ? 1 : 0);
    }

    private static function get(string $name, mixed $default): mixed
    {
        // PHP constant first
        if (defined($name)) {
            return constant($name);
        }
        // Environment variable
        $env = getenv($name);
        if ($env !== false && $env !== '') {
            return $env;
        }
        return $default;
    }

    private static function sanitize_lane_name(string $name, string $default): string
    {
        $name = preg_replace('/[^a-zA-Z0-9_.:-]+/', '-', trim($name));
        if ($name === '' || $name === 'wp_cron' || $name === 'action_scheduler') {
            return $default;
        }

        return $name;
    }

    private static function normalize_int_list(mixed $value): array
    {
        $items = is_array($value) ? $value : [$value];
        $result = [];
        foreach ($items as $item) {
            if ($item === '' || $item === null) {
                continue;
            }
            $result[] = (int) $item;
        }

        return array_values(array_unique(array_filter($result)));
    }

    private static function strict_network_ids(array $items): array
    {
        $network_ids = [];
        foreach ($items as $network_id) {
            if (!is_int($network_id) && !is_string($network_id)) {
                throw new \RuntimeException('Dedicated-network exclusions contain an invalid network ID');
            }
            $network_id = trim((string) $network_id);
            if (!preg_match('/^[1-9][0-9]*$/', $network_id)) {
                throw new \RuntimeException('Dedicated-network exclusions contain an invalid network ID');
            }
            $network_ids[] = (int) $network_id;
        }

        return array_values(array_unique($network_ids));
    }

    private static function normalize_string_list(mixed $value): array
    {
        if (is_string($value)) {
            $value = explode(',', $value);
        }

        $items = is_array($value) ? $value : [$value];
        $result = [];
        foreach ($items as $item) {
            $item = trim((string) $item);
            if ($item !== '') {
                $result[] = $item;
            }
        }

        return array_values(array_unique($result));
    }
}
