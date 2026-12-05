# infra/compute/outputs.tf
output "instance_id" {
  value = aws_instance.compute.id
}

output "instance_public_ip" {
  value = aws_instance.compute.public_ip
}

output "ssh_command" {
  value = "ssh -i ~/.ssh/wiki_obs_ed25519 ubuntu@${aws_instance.compute.public_ip}"
}
