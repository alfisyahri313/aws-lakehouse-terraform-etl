terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source = "hashicorp/aws"
      # Pinned below 5.70 to avoid transition_default_minimum_object_size polling hang on LocalStack 3.8.
      version = ">= 5.60, < 5.70"
    }
  }
}
