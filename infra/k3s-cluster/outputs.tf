output "server_instance_id" {
  value       = aws_instance.k3s_server.id
  description = "EC2 instance ID of k3s control plane server"
}

output "server_public_ip" {
  value       = aws_instance.k3s_server.public_ip
  description = "Public IP of k3s server"
}

output "server_private_ip" {
  value       = aws_instance.k3s_server.private_ip
  description = "Private VPC IP of k3s server"
}

output "agent_instance_ids" {
  value       = aws_instance.k3s_agent[*].id
  description = "EC2 instance IDs of dedicated k3s worker nodes"
}

output "agent_private_ips" {
  value       = aws_instance.k3s_agent[*].private_ip
  description = "Private VPC IPs of dedicated k3s worker nodes"
}
