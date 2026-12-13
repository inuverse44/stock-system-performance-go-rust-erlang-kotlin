variable "project" {
  type = string
  validation {
    condition     = length(var.project) > 0
    error_message = "project must not be empty"
  }
}

variable "blocked_account_domain" {
  type = string
  validation {
    condition     = length(var.blocked_account_domain) > 0
    error_message = "blocked_account_domain must not be empty"
  }
}

variable "run" {
  type    = bool
  default = false
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "zone" {
  type    = string
  default = "us-central1-a"
}

variable "spot" {
  type    = bool
  default = true
}

variable "machine_type" {
  type    = string
  default = "c3d-standard-16"
}

variable "disk_type" {
  type    = string
  default = "pd-ssd"
}

variable "disk_gb" {
  type    = number
  default = 100
}

variable "max_hours" {
  type    = number
  default = 8
}

variable "src_tgz" {
  type    = string
  default = "/tmp/src.tgz"
}

variable "phases" {
  type    = string
  default = ""
  validation {
    condition     = alltrue([for p in compact(split(" ", var.phases)) : contains(["install", "build", "startup", "memory", "tput", "rate", "scenes", "rampd"], p)])
    error_message = "phases must be words from: install build startup memory tput rate scenes rampd"
  }
}

variable "bench_env" {
  type    = map(string)
  default = {}
  validation {
    condition     = alltrue([for k in keys(var.bench_env) : contains(["SHARDS", "REPS", "TPUT_STORES", "RATE_STORES", "EVENTS_PER_STORE", "SEARCH_STEPS", "MIN_STAGE_SECONDS", "STAGE_TIMEOUT_FACTOR", "STAGE_TIMEOUT_SLACK", "STAGE_LOAD_LIMIT", "STARTUP_REPS", "MEM_REPS", "MEM_STORES", "RATE_QUEUES", "SCENES", "SCENE_REPS", "SCENE_SPEED", "SCENE_STORES", "SCENE_BURST", "SCENE_LIMIT_MS", "SCENE_SHARE", "RAMPD_STEPS", "RAMPD_SECONDS", "RAMPD_REPS", "P99_MS", "SLACK", "METRIC_LANGS"], k)])
    error_message = "bench_env keys must be names that compare/run_cloud.sh reads (not PHASES, which has its own variable)"
  }
  validation {
    condition     = alltrue([for v in values(var.bench_env) : can(regex("^[A-Za-z0-9 ._-]*$", v))])
    error_message = "bench_env values may contain only letters, digits, spaces, dots, underscores and hyphens"
  }
}
