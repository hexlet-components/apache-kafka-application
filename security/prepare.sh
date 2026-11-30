#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p secrets
rm -f secrets/truststore.p12
printf '%s' changeit >secrets/password.txt
printf '%s\n' 'KafkaServer { org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="admin-lab" user_admin="admin-lab"; };' >secrets/jaas.conf
rm -f secrets/server.p12
keytool() {
	docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/secrets:/secrets" \
		--entrypoint keytool apache/kafka:4.4.0 "$@"
}
keytool -genkeypair -alias kafka -keyalg RSA -keysize 2048 -validity 30 \
	-dname CN=localhost -ext SAN=dns:localhost,dns:kafka,ip:127.0.0.1 \
	-keystore /secrets/server.p12 -storetype PKCS12 -storepass changeit >/dev/null 2>&1
keytool -exportcert -rfc -alias kafka -keystore /secrets/server.p12 -storepass changeit \
	-file /secrets/ca.pem >/dev/null 2>&1
keytool -importcert -noprompt -alias kafka -file /secrets/ca.pem \
	-keystore /secrets/truststore.p12 -storetype PKCS12 -storepass changeit >/dev/null 2>&1
for role in admin publisher reader; do
	cat >"secrets/$role.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="$role" password="$role-lab";
ssl.truststore.location=/etc/kafka/secrets/truststore.p12
ssl.truststore.password=changeit
ssl.truststore.type=PKCS12
EOF
done
chmod 644 secrets/*
