# Infrastructure as code for the live feed on Google Cloud: Pub/Sub (event log), Memorystore (cache), Cloud Run (scorer + API).
# Not applied from this repo; `terraform plan` shows what it would create.
variable "project" {}
variable "region" { default = "europe-west1" }

resource "google_pubsub_topic" "plays" { name = "nfl-plays" }

resource "google_pubsub_subscription" "scorer" {
  name                 = "scorer"
  topic                = google_pubsub_topic.plays.name
  ack_deadline_seconds = 10
  enable_message_ordering = true            # ordered per game_id (the ordering key)
}

resource "google_redis_instance" "cache" {
  name           = "wp-cache"
  memory_size_gb = 1
  region         = var.region
}

resource "google_service_account" "scorer" { account_id = "wp-scorer" }
resource "google_service_account" "api"    { account_id = "wp-api" }

# least privilege: the scorer may only subscribe; the API may only read the cache network
resource "google_pubsub_subscription_iam_member" "scorer_sub" {
  subscription = google_pubsub_subscription.scorer.name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${google_service_account.scorer.email}"
}

resource "google_cloud_run_v2_service" "api" {
  name     = "wp-api"
  location = var.region
  template {
    service_account = google_service_account.api.email
    scaling {
      min_instance_count = 1
      max_instance_count = 20
    }
    containers {
      image = "europe-west1-docker.pkg.dev/${var.project}/wp/wp:latest"
      env {
        name  = "ROLE"
        value = "api"
      }
      env {
        name  = "REDIS"
        value = google_redis_instance.cache.host
      }
    }
  }
}
