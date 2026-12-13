"""Constants for the NAS 115 Backup Monitor integration."""

DOMAIN = "nasbackup_monitor"
NAME = "NAS 115 Backup"
MANUFACTURER = "nasbackup"
MODEL = "Read-only monitor API"
VERSION = "1.0.0"

CONF_URLBASE = "urlbase"
CONF_TOKEN = "token"

API_PATH = "/api/monitor"
DEFAULT_SCAN_INTERVAL = 5
REQUEST_TIMEOUT = 10.0

ACTIVE_JOB_STATUSES = frozenset({"RUNNING", "PAUSED", "BLOCKED"})
FAILED_STATUS = "FAILED"
TASK_SENSOR_PREFIX = "NasBackup Task"
