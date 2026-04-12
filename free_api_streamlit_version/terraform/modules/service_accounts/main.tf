locals {
  all_accounts = {
    for name, config in var.service_accounts :
    name => {
      account_id   = "${var.service_account_id}-${name}"
      display_name = config.display_name
      description = config.description
    }
  }
}

resource "google_service_account" "accounts" {
  for_each = local.all_accounts
  
  account_id   = each.value.account_id
  display_name = each.value.display_name
  description = each.value.description
}