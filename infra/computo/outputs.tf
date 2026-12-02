output "cluster_id" {
  description = "ID del clúster (j-XXXX) para `aws emr add-steps`."
  value       = aws_emr_cluster.dengue.id
}

output "primario_dns" {
  value = aws_emr_cluster.dengue.master_public_dns
}
