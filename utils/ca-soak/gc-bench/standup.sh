#!/bin/bash
# standup.sh NAME STORE(rustfs|s3|gcs) BINARY PORT_BASE [EXTRA_COMPOSE_FILE] : bring a two-server stand up without the soak harness.
set -eu
NAME=$1; STORE=$2; BIN=$3; BASE=$4; EXTRA=${5:-}
W=${GCB_WORK:?set GCB_WORK to a work directory}
G=$(cd "$(dirname "$0")" && pwd)

S=$(cd "$(dirname "$0")/.." && pwd)
D=$W/runs/$NAME; mkdir -p $D/cfg $D/collect
PFX=ca_gcbench_$(date +%m%d)_${NAME//-/_}
cd $S
ENVF=""
case $STORE in
  rustfs) FILES="-f docker-compose.yml -f gc-bench/compose.rustfs-1.0.7-relaxed.yml" ;;
  rustfs-strict) FILES="-f docker-compose.yml" ;;
  s3) for f in storage_conf_awss3_ch1.xml storage_conf_awss3_ch2.xml fsck_only_aws.xml; do
        sed -E "s#https://test-altinity-support-team\.s3\.us-east-1\.amazonaws\.com/[^/]+/#https://${GCB_S3_BUCKET:?}.s3.${GCB_S3_REGION:?}.amazonaws.com/$PFX/#; s#<region>us-east-1</region>#<region>${GCB_S3_REGION}</region>#" configs/$f > $D/cfg/$f
      done; FILES="-f docker-compose-awss3.yml" ;;
  gcs) ENVF="--env-file configs/gcs.env"; for f in storage_conf_gcs_ch1.xml storage_conf_gcs_ch2.xml fsck_only_gcs.xml; do
        sed -E "s#(https://storage\.googleapis\.com/[^/]+/)[^/]+/#\1$PFX/#" configs/$f > $D/cfg/$f
      done; FILES="-f docker-compose-gcs.yml" ;;
esac
[ -n "$EXTRA" ] && FILES="$FILES -f $EXTRA"
cat > $D/compose.override.yml <<Y
services:
  ch1:
    ports: !override
      - "127.0.0.1:$((BASE+11)):8123"
      - "127.0.0.1:$((BASE+10)):9000"
    volumes:
      - /var/log/clickhouse-server
      - $S/configs/soak_system_logs.xml:/etc/clickhouse-server/config.d/zz_soak_system_logs.xml:ro
  ch2:
    ports: !override
      - "127.0.0.1:$((BASE+21)):8123"
      - "127.0.0.1:$((BASE+20)):9000"
    volumes:
      - /var/log/clickhouse-server
      - $S/configs/soak_system_logs.xml:/etc/clickhouse-server/config.d/zz_soak_system_logs.xml:ro
Y
echo "$NAME store=$STORE base=$BASE prefix=$PFX bin=$BIN extra=$EXTRA (drain bench, no harness)" > $D/launch.txt
CA_SOAK_CLICKHOUSE_BINARY=$BIN CA_SOAK_CLOUD_CONF_DIR=$D/cfg docker compose -p gcb-$NAME $ENVF $FILES -f $D/compose.override.yml up -d > $D/up.log 2>&1
echo "up rc=$? ($NAME)"
