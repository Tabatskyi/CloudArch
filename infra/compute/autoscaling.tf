# Latency-Driven Autoscaling Policy (p99 Request Latency — NOT CPU)
# Models horizontal shard scaling for AWS deployments aligned with ADR-0014.

variable "min_shard_groups" {
  description = "Minimum number of active shard groups"
  type        = number
  default     = 2
}

variable "max_shard_groups" {
  description = "Maximum number of active shard groups"
  type        = number
  default     = 4
}

variable "p99_scale_up_threshold_ms" {
  description = "Coordinator p99 latency threshold in milliseconds to trigger scale-up"
  type        = number
  default     = 50
}

variable "p99_scale_down_threshold_ms" {
  description = "Coordinator p99 latency threshold in milliseconds to allow scale-down"
  type        = number
  default     = 15
}

resource "aws_launch_template" "kv_shard" {
  name_prefix   = "${var.environment}-kv-shard-"
  image_id      = data.aws_ami.al2023.id
  instance_type = var.instance_type
  key_name      = var.key_name

  vpc_security_group_ids = [aws_security_group.shard.id]

  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      volume_size           = var.volume_size
      volume_type           = "gp2"
      delete_on_termination = true
    }
  }

  tag_specifications {
    resource_type = "instance"
    tags = {
      Name        = "${var.environment}-kv-shard-asg"
      Environment = var.environment
      ManagedBy   = "OpenTofu"
      Role        = "storage-shard-autoscaled"
    }
  }
}

resource "aws_autoscaling_group" "kv_shards" {
  name                = "${var.environment}-kv-shard-asg"
  min_size            = var.min_shard_groups * var.replicas_per_group
  max_size            = var.max_shard_groups * var.replicas_per_group
  desired_capacity    = var.shard_group_count * var.replicas_per_group
  vpc_zone_identifier = local.selected_private_subnet_ids
  health_check_type   = "EC2"

  launch_template {
    id      = aws_launch_template.kv_shard.id
    version = "$Latest"
  }

  tag {
    key                 = "Environment"
    value               = var.environment
    propagate_at_launch = true
  }
}

resource "aws_autoscaling_policy" "scale_up_p99" {
  name                   = "${var.environment}-kv-scale-up-p99"
  autoscaling_group_name = aws_autoscaling_group.kv_shards.name
  adjustment_type        = "ChangeInCapacity"
  scaling_adjustment     = var.replicas_per_group
  cooldown               = 60
  policy_type            = "SimpleScaling"
}

resource "aws_autoscaling_policy" "scale_down_p99" {
  name                   = "${var.environment}-kv-scale-down-p99"
  autoscaling_group_name = aws_autoscaling_group.kv_shards.name
  adjustment_type        = "ChangeInCapacity"
  scaling_adjustment     = -1 * var.replicas_per_group
  cooldown               = 300
  policy_type            = "SimpleScaling"
}

resource "aws_cloudwatch_metric_alarm" "high_p99_latency" {
  alarm_name          = "${var.environment}-kv-high-p99-latency"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "CoordinatorP99LatencyMs"
  namespace           = "CloudArchKV"
  period              = 60
  statistic           = "Maximum"
  threshold           = var.p99_scale_up_threshold_ms
  alarm_description   = "Triggers shard scale-up when coordinator p99 latency exceeds ${var.p99_scale_up_threshold_ms}ms"
  alarm_actions       = [aws_autoscaling_policy.scale_up_p99.arn]
}

resource "aws_cloudwatch_metric_alarm" "low_p99_latency" {
  alarm_name          = "${var.environment}-kv-low-p99-latency"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 5
  metric_name         = "CoordinatorP99LatencyMs"
  namespace           = "CloudArchKV"
  period              = 60
  statistic           = "Maximum"
  threshold           = var.p99_scale_down_threshold_ms
  alarm_description   = "Triggers stabilized shard scale-down after 5m below ${var.p99_scale_down_threshold_ms}ms"
  alarm_actions       = [aws_autoscaling_policy.scale_down_p99.arn]
}
