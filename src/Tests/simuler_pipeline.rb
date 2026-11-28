# encoding: utf-8
# =============================================================================
# Test hors Logstash du script controle_qualite.rb
# Reproduit les étapes du pipeline (csv, normalisation, translate, date) avec du
# Ruby standard, applique le VRAI script de contrôle qualité sur tout le fichier,
# simule l'action "create" d'Elasticsearch (doublons) puis compare les volumes
# obtenus avec ceux annoncés par le manifeste du générateur.
#
# Usage : ruby tests/simuler_pipeline.rb donnees/mesures_signes_vitaux.csv donnees/manifeste_generation.json
# =============================================================================
require 'csv'
require 'json'
require 'time'

module LogStash
  class Timestamp
    def initialize(t) @t = t end
    def to_i; @t.to_i end
    def to_s; @t.utc.iso8601(3) end
  end
end

# Evénement minimal compatible avec l'API Logstash utilisée par le script
class Event
  def initialize(h) @d = h; @m = {} end
  def chemin(p) p.start_with?('[') ? p.scan(/\[([^\]]+)\]/).flatten : [p] end
  def get(p)
    k = chemin(p)
    return k.size == 1 ? @m : dig(@m, k[1..]) if k[0] == '@metadata'
    dig(@d, k)
  end
  def dig(h, k) k.reduce(h) { |a, x| a.is_a?(Hash) ? a[x] : nil } end
  def set(p, v)
    k = chemin(p); base = (k[0] == '@metadata') ? (k = k[1..]; @m) : @d
    k[0..-2].each { |x| base = (base[x] ||= {}) }
    base[k[-1]] = v
  end
  def remove(p) k = chemin(p); (k.size == 1 ? @d : dig(@d, k[0..-2]))&.delete(k[-1]) end
  def to_hash; @d.dup end
  def tag(t) (@d['tags'] ||= []) << t end
end

COLS = %w[mesure_id patient_id sexe age service chambre dispositif_id horodatage
          frequence_cardiaque spo2 tension_systolique tension_diastolique temperature
          frequence_respiratoire sous_oxygene commentaire_soignant]
SERVICES = { 'cardiologie' => 'Cardiologie', 'cardio' => 'Cardiologie',
             'reanimation' => 'Réanimation', 'rea' => 'Réanimation', 'urgences' => 'Urgences',
             'pneumologie' => 'Pneumologie', 'pneumo' => 'Pneumologie',
             'geriatrie' => 'Gériatrie', 'medecine interne' => 'Médecine interne' }

load File.expand_path('../logstash/scripts/controle_qualite.rb', __dir__)
register('debut_periode' => '2026-10-01T00:00:00Z', 'fin_periode' => '2026-10-08T00:00:00Z')

csv_path, manifeste_path = ARGV
lus = 0; entete = 0; rejets = []; indexes = {}; doublons = 0
File.foreach(csv_path, encoding: 'UTF-8') do |ligne|
  lus += 1
  ligne = ligne.chomp
  if ligne =~ /^mesure_id,patient_id,/ then entete += 1; next end
  h = { 'message' => ligne, 'log' => { 'file' => { 'path' => csv_path } },
        'host' => { 'name' => 'test' }, 'event' => { 'original' => ligne }, '@version' => '1' }
  e = Event.new(h)
  begin
    vals = CSV.parse_line(ligne)
    vals.each_with_index do |v, i|
      next if v.nil? || v.empty?
      e.set(i < COLS.size ? COLS[i] : "column#{i + 1}", v)
    end
  rescue CSV::MalformedCSVError
    e.tag('_csvparsefailure')
  end
  e.set('[@metadata][brut]', { 'service' => e.get('service'), 'sexe' => e.get('sexe') })
  COLS.each { |c| v = e.get(c); e.set(c, v.strip) if v.is_a?(String) }
  if (s = e.get('service'))
    s = s.downcase.gsub(/[éèêë]/, 'e').gsub(/[àâä]/, 'a').gsub(/[îï]/, 'i')
         .gsub(/[ôö]/, 'o').gsub(/[ùûü]/, 'u').gsub(/\s+/, ' ')
    e.set('service', SERVICES.fetch(s, '__INCONNU__'))
  end
  if (d = e.get('horodatage'))
    begin
      raise ArgumentError unless d =~ /\A\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\z/
      e.set('horodatage', LogStash::Timestamp.new(Time.strptime(d + ' UTC', '%Y-%m-%d %H:%M:%S %Z')))
    rescue ArgumentError
      e.tag('_date_invalide')
    end
  end
  out = filter(e).first
  if out.get('[@metadata][rejet]')
    rejets << out.to_hash
  elsif indexes.key?(out.get('[@metadata][doc_id]'))
    doublons += 1                                 # Elasticsearch : 409 version_conflict
  else
    indexes[out.get('[@metadata][doc_id]')] = out.to_hash
  end
end

m = JSON.parse(File.read(manifeste_path))
att = m['resultats_attendus_ingestion']
cli = m['resultats_cliniques_attendus']
docs = indexes.values
compte = ->(liste, cle) { liste.flat_map { |d| Array(d[cle]) }.tally.sort.to_h }
res = {
  'lus' => [lus, att['evenements_lus_par_logstash']],
  'entete' => [entete, att['entete_ignoree']],
  'rejets' => [rejets.size, att['rejets_qualite']],
  'doublons' => [doublons, att['doublons_refuses']],
  'indexes' => [docs.size, att['documents_indexes']],
  'corrections' => [docs.count { |d| !d['corrections'].empty? }, att['corrections_appliquees']],
  'en_alerte' => [docs.count { |d| d['statut'] == 'alerte' }, cli['mesures_en_alerte']],
  'alertes_par_type' => [compte.(docs, 'alertes'), cli['alertes_par_type']],
  'niveau_gravite' => [compte.(docs, 'niveau_gravite'), cli['niveau_gravite']],
}
ok = true
res.each do |k, (obtenu, attendu)|
  bon = obtenu == attendu; ok &&= bon
  puts format('%-18s %-6s obtenu=%s attendu=%s', k, bon ? 'OK' : 'ECART', obtenu, attendu)
end
puts "Rejets par catégorie : #{compte.(rejets, 'categorie_anomalie')}"
attendu_cat = m['anomalies_par_categorie'].reject { |c, _| c == 'format_non_normalise' }
                                          .transform_values { |v| v['total'] }.sort.to_h
bon = compte.(rejets, 'categorie_anomalie') == attendu_cat; ok &&= bon
puts "Catégories attendues  : #{attendu_cat} -> #{bon ? 'OK' : 'ECART'}"
puts "Corrections appliquées : #{compte.(docs, 'corrections')}"
champs = docs.flat_map(&:keys).uniq.sort
puts "Champs envoyés à sante-mesures-v1 (#{champs.size}) : #{champs.join(', ')}"
mapping = JSON.parse(File.read(File.expand_path('../elasticsearch/mapping_sante-mesures-v1.json', __dir__)))
hors = champs - mapping['mappings']['properties'].keys
ok &&= hors.empty?
puts "Champs absents du mapping strict : #{hors.empty? ? 'aucun (OK)' : hors}"
puts "Exemple de document valide :"; puts JSON.pretty_generate(docs.find { |d| d['statut'] == 'alerte' && d['commentaire_soignant'] })
puts "Exemple de rejet :"; puts JSON.pretty_generate(rejets.first)
puts ok ? "\nRESULTAT : toutes les vérifications sont conformes" : "\nRESULTAT : écarts à analyser"
exit(ok ? 0 : 1)
