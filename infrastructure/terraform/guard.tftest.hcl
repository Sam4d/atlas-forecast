mock_provider "aws" {}
run "disabled" {
  command = plan
  assert {
    condition     = length(aws_s3_bucket.lake) == 0 && length(aws_ecr_repository.api) == 0 && length(aws_budgets_budget.guard) == 0
    error_message = "Default planning must not allocate resources."
  }
}
run "missing_budget" {
  command = plan
  variables {
    enabled = true
  }
  expect_failures = [var.account_id, var.alert_email, var.monthly_usd]
}
run "private_lake" {
  command = plan
  variables {
    enabled     = true
    monthly_usd = 1
    account_id  = "123456789012"
    alert_email = "test@example.invalid"
  }
  assert {
    condition     = aws_s3_bucket_public_access_block.lake["atlas-benchmark"].block_public_policy && !aws_s3_bucket.lake["atlas-benchmark"].force_destroy
    error_message = "Storage must be private and reject destructive removal."
  }
}
