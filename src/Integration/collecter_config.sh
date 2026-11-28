#!/bin/bash
# Projet final ELK + Spark - Collecte des configurations et des caractéristiques d'une machine (SOMDA / KOUMA)
#
# À lancer sur CHAQUE machine (ELK-01, ELK-02, SPARK-01) :   sudo bash collecter_config.sh
# Produit ~/collecte_<machine>.tgz : fichiers de configuration réels (secrets masqués) + fiche système.
# Toute ligne contenant password, secret, token, key ou keystore voit sa valeur remplacée par ********.

set -u
H=$(hostname -s)
U=${SUDO_USER:-$USER}
D=$(eval echo "~$U")/collecte_$H
rm -rf "$D" && mkdir -p "$D/config"

copier() {   # copier <fichier> : copie avec masquage des valeurs sensibles
  [ -f "$1" ] || return 0
  local dest="$D/config$(dirname "$1")"
  mkdir -p "$dest"
  sed -E 's/^([[:space:]]*[^#]*(password|passwd|secret|token|apikey|api_key|keystore|encryptionKey)[^:=]*[:=])[[:space:]]*.*/\1 ********/I' \
      "$1" > "$dest/$(basename "$1")"
}

for f in /etc/elasticsearch/elasticsearch.yml /etc/elasticsearch/jvm.options /etc/elasticsearch/jvm.options.d/*.options \
         /etc/kibana/kibana.yml /etc/logstash/logstash.yml /etc/logstash/pipelines.yml /etc/logstash/jvm.options \
         /etc/netplan/*.yaml /etc/hosts /etc/hostname \
         /opt/sante/tp5/settings/v2/logstash.yml /opt/sante/tp5/settings/v2/pipelines.yml \
         /opt/sante/tp5/conf/v2/sante-ingestion-v2.conf /opt/sante/tp5/conf/v2/controle_qualite_v2.rb \
         /opt/sante/tp5/conf/v2/sante-dlq.conf; do
  copier "$f"
done
SPARK_DIR=${SPARK_HOME:-/opt/spark}
for f in "$SPARK_DIR"/conf/spark-defaults.conf "$SPARK_DIR"/conf/spark-env.sh "$SPARK_DIR"/conf/log4j2.properties; do
  copier "$f"
done

{
  echo "=== Machine : $H   (collecte du $(date -Iseconds))"
  echo; echo "=== Système";    grep -E '^(PRETTY_NAME|VERSION)=' /etc/os-release; uname -r
  echo; echo "=== Processeur"; lscpu | grep -E '^(Architecture|CPU\(s\)|Model name|Thread|Core)'
  echo; echo "=== Mémoire";    free -h
  echo; echo "=== Disque";     df -h / | tail -1
  echo; echo "=== Réseau";     ip -br -4 address | grep -v '^lo'
  echo; echo "=== Ports en écoute"; ss -tlnp 2>/dev/null | grep -E ':(9200|9300|5601|9600|4040|22)\b' | awk '{print $4, $6}'
  echo; echo "=== Services";   for s in elasticsearch kibana logstash; do
    [ -f "/lib/systemd/system/$s.service" ] || [ -f "/usr/lib/systemd/system/$s.service" ] && echo "$s : $(systemctl is-active $s)"; done
  echo; echo "=== Versions"
  [ -x /usr/share/elasticsearch/bin/elasticsearch ] && dpkg -l elasticsearch kibana logstash 2>/dev/null | awk '/^ii/{print $2, $3}'
  command -v java >/dev/null && java -version 2>&1 | head -1
  command -v python3 >/dev/null && python3 --version
  [ -x "$SPARK_DIR/bin/spark-submit" ] && "$SPARK_DIR/bin/spark-submit" --version 2>&1 | grep -E 'version|Scala' | head -2
} > "$D/systeme.txt" 2>&1

chown -R "$U":"$U" "$D"
tar czf "$D.tgz" -C "$(dirname "$D")" "collecte_$H" && chown "$U":"$U" "$D.tgz"
echo "Fiche système :"; cat "$D/systeme.txt"
echo; echo "Fichiers de configuration collectés :"; (cd "$D/config" && find . -type f | sort)
echo; echo "Archive : $D.tgz"
