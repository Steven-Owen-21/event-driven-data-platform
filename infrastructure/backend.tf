# Local backend for development
# For production/demo, switch to S3 backend:
#
# terraform {
#   backend "s3" {
#     bucket         = "ecommerce-analytics-terraform-state"
#     key            = "infrastructure/terraform.tfstate"
#     region         = "eu-west-2"
#     dynamodb_table = "terraform-state-lock"
#     encrypt        = true
#   }
# }

terraform {
  backend "local" {
    path = "terraform.tfstate"
  }
}
