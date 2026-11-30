output "resource_group" {
  value = azurerm_resource_group.main.name
}

output "aks_name" {
  value = azurerm_kubernetes_cluster.main.name
}

output "acr_name" {
  value = azurerm_container_registry.main.name
}

output "acr_login_server" {
  value = azurerm_container_registry.main.login_server
}

# Values to store as GitHub Actions secrets for the deploy workflow
output "github_azure_client_id" {
  value = azurerm_user_assigned_identity.github_deploy.client_id
}

output "github_azure_tenant_id" {
  value = data.azurerm_client_config.current.tenant_id
}

output "github_azure_subscription_id" {
  value = data.azurerm_client_config.current.subscription_id
}
