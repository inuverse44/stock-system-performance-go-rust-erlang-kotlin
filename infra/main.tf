provider "google" {
  project = var.project
  region  = var.region
  zone    = var.zone
}

data "google_client_openid_userinfo" "me" {}

resource "terraform_data" "account_guard" {
  lifecycle {
    precondition {
      condition     = !endswith(lower(data.google_client_openid_userinfo.me.email), "@${lower(var.blocked_account_domain)}")
      error_message = "refusing to run with an account in the blocked domain"
    }
  }
}

resource "google_project_service" "apis" {
  for_each           = toset(["compute.googleapis.com", "storage.googleapis.com"])
  service            = each.key
  disable_on_destroy = false
  depends_on         = [terraform_data.account_guard]
}

resource "google_service_account" "bench" {
  account_id = "stock-bench-vm"
  depends_on = [terraform_data.account_guard]
}

resource "google_storage_bucket" "bench" {
  name                        = "${var.project}-bench"
  location                    = upper(var.region)
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type = "Delete"
    }
  }
  depends_on = [terraform_data.account_guard, google_project_service.apis]
}

resource "google_storage_bucket_iam_member" "bench" {
  bucket = google_storage_bucket.bench.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.bench.email}"
}

resource "google_compute_network" "bench" {
  name                    = "stock-bench"
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "bench" {
  name          = "stock-bench"
  region        = var.region
  network       = google_compute_network.bench.id
  ip_cidr_range = "10.10.0.0/24"
}

resource "google_compute_firewall" "deny_ingress" {
  name          = "stock-bench-deny-ingress"
  network       = google_compute_network.bench.name
  direction     = "INGRESS"
  priority      = 1000
  source_ranges = ["0.0.0.0/0"]
  deny {
    protocol = "all"
  }
}

resource "google_storage_bucket_object" "src" {
  count  = var.run ? 1 : 0
  bucket = google_storage_bucket.bench.name
  name   = "src/${filesha256(var.src_tgz)}.tgz"
  source = var.src_tgz
}

resource "google_compute_instance" "bench" {
  count        = var.run ? 1 : 0
  name         = "stock-bench-${substr(filesha256(var.src_tgz), 0, 8)}"
  machine_type = var.machine_type
  boot_disk {
    auto_delete = true
    initialize_params {
      image = "debian-cloud/debian-12"
      size  = var.disk_gb
      type  = var.disk_type
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.bench.id
    access_config {}
  }
  scheduling {
    provisioning_model          = var.spot ? "SPOT" : "STANDARD"
    preemptible                 = var.spot
    automatic_restart           = false
    on_host_maintenance         = var.spot ? "TERMINATE" : "MIGRATE"
    instance_termination_action = "DELETE"
    max_run_duration {
      seconds = var.max_hours * 3600
    }
  }
  service_account {
    email  = google_service_account.bench.email
    scopes = ["https://www.googleapis.com/auth/devstorage.read_write"]
  }
  metadata_startup_script = templatefile("${path.module}/startup.sh.tftpl", {
    bucket = google_storage_bucket.bench.name
    src    = google_storage_bucket_object.src[0].name
    run_id = substr(filesha256(var.src_tgz), 0, 8)
    phases = var.phases
    env    = var.bench_env
  })
  depends_on = [google_project_service.apis, google_storage_bucket_iam_member.bench]
}
