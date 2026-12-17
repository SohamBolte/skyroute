#!/bin/bash
# Run the SkyReroute experiments on EC2.
#
#   deploy/aws-bench.sh up      # key pair, security group, 8 x c5.large across 3 AZs, agents
#   deploy/aws-bench.sh run     # bench all on the load generator (background)
#   deploy/aws-bench.sh status  # tail the bench log
#   deploy/aws-bench.sh seed [f] # copy a scaling.json (default results/aws/) so surge/failover/worstcase
#                               # can run without re-running scaling
#   deploy/aws-bench.sh fetch   # copy results (and bench.log) to results/$OUT
#   deploy/aws-bench.sh down    # terminate everything this script created
#
# OUT=aws-final deploy/aws-bench.sh run ... keeps a new run apart from results/aws.
# Uses whatever AWS credentials are in the environment. State (key, IPs) lives
# in $STATE (default .aws-bench/, git-ignored). Layout: 6 shard hosts, host i in
# zone i%3, so each shard's 3 replicas land in 3 different AZs; 1 gateway host;
# 1 load-generator host, which runs the bench and drives the others through
# `skyreroute agent`. Every instance powers off (and terminates) after 3 hours
# as a hard cost cap. c5.large in us-west-2 is about $0.085/h, so the whole
# cluster is about $0.70/h.
set -euo pipefail
cd "$(dirname "$0")/.."
REGION=${AWS_REGION:-us-west-2}
STATE=${STATE:-.aws-bench}
TYPE=${TYPE:-c5.large}
TAG=skyreroute-bench
OUT=${OUT:-aws}   # results folder: remote ~/$OUT, local results/$OUT
export AWS_DEFAULT_REGION=$REGION
mkdir -p "$STATE"
SSH_OPTS=(-i "$STATE/key.pem" -o StrictHostKeyChecking=no -o UserKnownHostsFile="$STATE/known_hosts" -o ConnectTimeout=10 -o LogLevel=ERROR)
pub() { awk -v n="sky-$1" '$1==n{print $4}' "$STATE/hosts.txt"; }
priv() { awk -v n="sky-$1" '$1==n{print $3}' "$STATE/hosts.txt"; }
rsh() { local h=$1; shift; ssh "${SSH_OPTS[@]}" "ec2-user@$h" "$@" </dev/null; }

up() {
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$STATE/skyreroute" ./cmd/skyreroute
  local vpc ami sg myip
  vpc=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
  ami=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 --query Parameter.Value --output text)
  myip=$(curl -s https://checkip.amazonaws.com)
  [ -f "$STATE/key.pem" ] || { aws ec2 create-key-pair --key-name $TAG --key-type ed25519 --query KeyMaterial --output text >"$STATE/key.pem"; chmod 600 "$STATE/key.pem"; }
  sg=$(aws ec2 create-security-group --group-name $TAG --description "SkyReroute bench cluster" --vpc-id "$vpc" --query GroupId --output text)
  aws ec2 authorize-security-group-ingress --group-id "$sg" --protocol tcp --port 22 --cidr "$myip/32" >/dev/null
  aws ec2 authorize-security-group-ingress --group-id "$sg" --protocol -1 --source-group "$sg" >/dev/null
  cat >"$STATE/userdata.sh" <<'EOF'
#!/bin/bash
shutdown -h +180
cat > /etc/sysctl.d/99-bench.conf <<'X'
net.ipv4.ip_local_port_range = 10240 65535
net.ipv4.tcp_tw_reuse = 1
net.core.somaxconn = 4096
net.ipv4.tcp_max_syn_backlog = 8192
X
sysctl --system
printf '* soft nofile 200000\n* hard nofile 200000\n' > /etc/security/limits.d/99-bench.conf
EOF
  local ids=()
  for spec in shard0:a shard1:b shard2:c shard3:a shard4:b shard5:c gateway:a loadgen:a; do
    local name=${spec%%:*} az=$REGION${spec##*:} subnet tags disk
    tags='[{"ResourceType":"instance","Tags":[{"Key":"Project","Value":"'$TAG'"},{"Key":"Name","Value":"sky-'$name'"}]}]'
    disk='[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":8,"VolumeType":"gp3","DeleteOnTermination":true}}]'
    subnet=$(aws ec2 describe-subnets --filters Name=vpc-id,Values="$vpc" Name=availability-zone,Values="$az" Name=default-for-az,Values=true --query 'Subnets[0].SubnetId' --output text)
    ids+=("$(aws ec2 run-instances --image-id "$ami" --instance-type "$TYPE" --key-name $TAG --security-group-ids "$sg" \
      --subnet-id "$subnet" --associate-public-ip-address --instance-initiated-shutdown-behavior terminate \
      --user-data "file://$STATE/userdata.sh" \
      --block-device-mappings "$disk" \
      --tag-specifications "$tags" \
      --query 'Instances[0].InstanceId' --output text)")
  done
  aws ec2 wait instance-running --instance-ids "${ids[@]}"
  aws ec2 describe-instances --instance-ids "${ids[@]}" \
    --query 'Reservations[].Instances[].[Tags[?Key==`Name`]|[0].Value,Placement.AvailabilityZone,PrivateIpAddress,PublicIpAddress]' \
    --output text | sort >"$STATE/hosts.txt"
  cat "$STATE/hosts.txt"
  for h in $(awk '{print $4}' "$STATE/hosts.txt"); do
    for _ in $(seq 20); do scp -q "${SSH_OPTS[@]}" "$STATE/skyreroute" "ec2-user@$h:skyreroute" 2>/dev/null && break; sleep 6; done
  done
  for n in shard0 shard1 shard2 shard3 shard4 shard5 gateway; do
    rsh "$(pub $n)" 'chmod +x skyreroute; ulimit -n 200000; nohup ./skyreroute agent -addr 0.0.0.0:7000 >agent.log 2>&1 </dev/null &'
  done
  rsh "$(pub loadgen)" 'chmod +x skyreroute'
}

run() {
  local sh; sh=$(for i in 0 1 2 3 4 5; do priv shard$i; done | paste -sd, -)
  rsh "$(pub loadgen)" "ulimit -n 200000; nohup ./skyreroute bench ${1:-all} -results $OUT -shard-hosts $sh -gateway-host $(priv gateway) >bench.log 2>&1 </dev/null & echo started"
}

case "${1:-}" in
  up) up ;;
  run) run "${2:-all}" ;;
  status) rsh "$(pub loadgen)" 'tail -5 bench.log' ;;
  seed) rsh "$(pub loadgen)" "mkdir -p $OUT" && scp -q "${SSH_OPTS[@]}" "${2:-results/aws/scaling.json}" "ec2-user@$(pub loadgen):$OUT/scaling.json" && echo "seeded $OUT/scaling.json" ;;
  fetch) mkdir -p "results/$OUT" && scp -q "${SSH_OPTS[@]}" "ec2-user@$(pub loadgen):$OUT/*.json" "ec2-user@$(pub loadgen):bench.log" "results/$OUT/" && ls "results/$OUT" ;;
  down)
    ids=$(aws ec2 describe-instances --filters Name=tag:Project,Values=$TAG Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text)
    [ -n "$ids" ] && aws ec2 terminate-instances --instance-ids $ids >/dev/null && aws ec2 wait instance-terminated --instance-ids $ids
    sg=$(aws ec2 describe-security-groups --filters Name=group-name,Values=$TAG --query 'SecurityGroups[0].GroupId' --output text)
    [ "$sg" != None ] && aws ec2 delete-security-group --group-id "$sg"
    aws ec2 delete-key-pair --key-name $TAG
    rm -f "$STATE/key.pem" "$STATE/hosts.txt"
    echo "terminated: ${ids:-none}" ;;
  *) sed -n '2,16p' "$0"; exit 2 ;;
esac
