# encoding: utf-8
# =============================================================================
# Contrôle qualité et enrichissement des mesures de signes vitaux - VERSION 2 (TP5)
# Appelé par le filtre ruby du pipeline sante-ingestion-v2.conf
#
# Différences avec la version du TP4 (règles de qualité et alertes INCHANGÉES) :
#  - ajoute à chaque document l'empreinte SHA-256 de la ligne source (empreinte)
#    et l'identifiant de l'exécution qui l'a produit (execution_id) ;
#  - injection de défaut contrôlée pour tester la dead letter queue : une mesure
#    dont le commentaire vaut exactement INJECTION_TEST_DLQ reçoit un champ non
#    prévu par le mapping strict -> refus 400 d'Elasticsearch -> DLQ.
#    Cette valeur n'existe que dans le lot de test tests/lot_test_dlq.csv.
#
# Entrée : un événement déjà découpé par le filtre csv, avec le service normalisé
#          (translate) et l'horodatage converti par le filtre date (si possible).
# Sortie : - événement VALIDE : champs typés, alertes cliniques calculées,
#            champs techniques supprimés -> index sante-mesures-v1
#          - événement REJETÉ : [@metadata][rejet] = true, catégories et motifs
#            renseignés, valeurs brutes conservées -> index sante-rejets-v1
# =============================================================================
require 'time'
require 'digest'

# Les référentiels sont des variables d'instance initialisées une seule fois,
# au démarrage du pipeline (méthode register).
def register(params)
  @obligatoires = %w[mesure_id patient_id sexe age service chambre dispositif_id
                     horodatage frequence_cardiaque spo2 tension_systolique
                     tension_diastolique temperature sous_oxygene].freeze

  # Limites physiologiques : au-delà, la valeur est impossible (erreur de saisie ou de capteur)
  @limites = {
    'age'                    => [0, 120],
    'frequence_cardiaque'    => [20, 250],
    'spo2'                   => [50, 100],
    'tension_systolique'     => [50, 260],
    'tension_diastolique'    => [20, 160],
    'frequence_respiratoire' => [4, 60],
    'temperature'            => [30.0, 44.0]
  }.freeze

  @sexes = {
    'f' => 'F', 'femme' => 'F', 'feminin' => 'F', 'féminin' => 'F',
    'm' => 'M', 'homme' => 'M', 'masculin' => 'M'
  }.freeze
  @booleens = { 'oui' => true, 'true' => true, '1' => true,
               'non' => false, 'false' => false, '0' => false }.freeze

  @champs_indexes = %w[mesure_id patient_id sexe age service chambre dispositif_id horodatage
                      frequence_cardiaque spo2 tension_systolique tension_diastolique
                      pression_arterielle_moyenne temperature frequence_respiratoire sous_oxygene
                      commentaire_soignant statut alertes nb_alertes niveau_gravite corrections
                      fichier_source empreinte execution_id @timestamp].freeze
  @debut = Time.iso8601(params.fetch('debut_periode', '2026-10-01T00:00:00Z')).to_i
  @fin   = Time.iso8601(params.fetch('fin_periode', '2026-10-08T00:00:00Z')).to_i
end

# ---------------------------------------------------------------------------
def filter(event)
  anomalies = []   # éléments : [categorie, motif, champ]
  corrections = []
  brut = event.get('[@metadata][brut]') || {}
  empreinte = event.get('[@metadata][empreinte]')
  execution = event.get('[@metadata][execution_id]')

  # 0. Ligne CSV illisible ou colonnes en trop
  tags = Array(event.get('tags'))
  anomalies << ['format_ligne_invalide', 'csv_illisible', 'message'] if tags.include?('_csvparsefailure')
  event.to_hash.keys.grep(/\Acolumn\d+\z/).each do |c|
    anomalies << ['champ_inattendu', 'colonne_supplementaire', c]
  end

  # 1. Champs obligatoires absents (le filtre csv ne crée pas les colonnes vides)
  @obligatoires.each do |c|
    v = event.get(c)
    anomalies << ['champ_manquant', "champ_obligatoire_absent:#{c}", c] if v.nil? || v.to_s.strip.empty?
  end

  # 2. Date : non reconnue par le filtre date, ou en dehors de la période étudiée
  h = event.get('horodatage')
  if tags.include?('_date_invalide')
    anomalies << ['date_invalide', 'date_non_reconnue', 'horodatage']
  elsif h.is_a?(LogStash::Timestamp) && !(h.to_i >= @debut && h.to_i < @fin)
    anomalies << ['date_invalide', 'date_hors_periode', 'horodatage']
  end

  # 3. Catégories : service (normalisé par translate) et sexe
  if event.get('service') == '__INCONNU__'
    anomalies << ['categorie_inconnue', 'service_hors_referentiel', 'service']
    event.set('service', brut['service'])            # on garde la valeur d'origine pour l'analyse
  elsif brut['service'] && brut['service'] != event.get('service')
    corrections << 'service_normalise'
  end
  sexe = event.get('sexe')
  unless sexe.nil?
    s = @sexes[sexe.to_s.strip.downcase]
    if s.nil?
      anomalies << ['categorie_inconnue', 'sexe_hors_referentiel', 'sexe']
    else
      corrections << 'sexe_normalise' if s != sexe
      event.set('sexe', s)
    end
  end
  o2 = event.get('sous_oxygene')
  unless o2.nil?
    b = @booleens[o2.to_s.strip.downcase]
    if b.nil?
      anomalies << ['categorie_inconnue', 'booleen_invalide', 'sous_oxygene']
    else
      corrections << 'booleen_normalise' unless %w[oui non].include?(o2)
      event.set('sous_oxygene', b)
    end
  end

  # 4. Valeurs numériques : format puis limites physiologiques
  valeurs = {}
  %w[age frequence_cardiaque spo2 tension_systolique tension_diastolique
     frequence_respiratoire].each do |c|
    v = event.get(c)
    next if v.nil?
    if v.to_s.strip =~ /\A-?\d+\z/
      valeurs[c] = v.to_s.strip.to_i
    else
      anomalies << ['valeur_numerique_incorrecte', "#{c}_non_numerique", c]
    end
  end
  t = event.get('temperature')
  unless t.nil?
    ts = t.to_s.strip
    if ts =~ /\A-?\d+,\d+\z/                       # décimale à la française
      ts = ts.tr(',', '.')
      corrections << 'temperature_virgule'
    end
    if ts =~ /\A-?\d+(\.\d+)?\z/
      tv = ts.to_f
      if tv >= 90.0 && tv <= 113.0                 # relevé en degrés Fahrenheit
        tv = (tv - 32.0) * 5.0 / 9.0
        corrections << 'temperature_fahrenheit_convertie'
      end
      valeurs['temperature'] = tv.round(1)
    else
      anomalies << ['valeur_numerique_incorrecte', 'temperature_non_numerique', 'temperature']
    end
  end
  valeurs.each do |c, v|
    mini, maxi = @limites[c]
    if v < mini || v > maxi
      anomalies << ['valeur_numerique_incorrecte', "#{c}_hors_limites", c]
    end
  end
  if valeurs['tension_systolique'] && valeurs['tension_diastolique'] &&
     valeurs['tension_diastolique'] >= valeurs['tension_systolique']
    anomalies << ['valeur_numerique_incorrecte', 'tension_incoherente', 'tension_diastolique']
  end

  fichier = event.get('[log][file][path]')

  # 5a. REJET : on garde tout, on explique pourquoi
  unless anomalies.empty?
    event.set('[@metadata][rejet]', true)
    event.set('categorie_anomalie', anomalies.map { |a| a[0] }.uniq)
    event.set('motifs_rejet', anomalies.map { |a| a[1] }.uniq)
    event.set('champs_en_erreur', anomalies.map { |a| a[2] }.uniq)
    event.set('nb_anomalies', anomalies.size)
    event.set('ligne_brute', event.get('message'))
    event.set('fichier_source', fichier) if fichier
    event.set('empreinte', empreinte) if empreinte
    event.set('execution_id', execution) if execution
    event.set('horodatage', h.to_s) unless h.nil?    # texte brut : l'index des rejets le stocke en keyword
    %w[message event log host @version].each { |c| event.remove(c) }
    id = event.get('mesure_id')
    event.set('[@metadata][doc_id]', id.to_s.empty? ? Digest::SHA1.hexdigest(event.get('ligne_brute').to_s) : id)
    return [event]
  end

  # 5b. VALIDE : typage, indicateurs et alertes cliniques
  valeurs.each { |c, v| event.set(c, v) }
  fc   = valeurs['frequence_cardiaque']
  spo2 = valeurs['spo2']
  sys  = valeurs['tension_systolique']
  dia  = valeurs['tension_diastolique']
  temp = valeurs['temperature']
  fr   = valeurs['frequence_respiratoire']
  event.set('pression_arterielle_moyenne', ((sys + 2 * dia) / 3.0).round(1))

  alertes = []
  alertes << 'tachycardie'  if fc > 120
  alertes << 'bradycardie'  if fc < 50
  alertes << 'hypoxie'      if spo2 < 92
  alertes << 'hypertension' if sys >= 160
  alertes << 'hypotension'  if sys < 90
  alertes << 'fievre'       if temp >= 38.5
  alertes << 'hypothermie'  if temp < 35.5
  alertes << 'tachypnee'    if !fr.nil? && fr > 24
  gravite = if spo2 < 85 || fc > 150 || fc < 40 || sys < 80 || temp >= 40.0 then 'critique'
            elsif alertes.size >= 2 then 'eleve'
            elsif alertes.size == 1 then 'modere'
            else 'aucun'
            end
  event.set('alertes', alertes)
  event.set('nb_alertes', alertes.size)
  event.set('statut', alertes.empty? ? 'normal' : 'alerte')
  event.set('niveau_gravite', gravite)
  event.set('corrections', corrections.uniq)
  event.set('fichier_source', fichier) if fichier
  event.set('empreinte', empreinte) if empreinte
  event.set('execution_id', execution) if execution

  # Seuls les champs prévus par le mapping (dynamic: strict) sont envoyés
  event.to_hash.keys.each do |c|
    event.remove(c) unless @champs_indexes.include?(c) || c.start_with?('@metadata')
  end
  # Injection de défaut contrôlée (lot de test uniquement) : champ hors mapping
  if event.get('commentaire_soignant') == 'INJECTION_TEST_DLQ'
    event.set('champ_non_prevu', 'injection controlee : refus attendu (mapping strict)')
  end
  event.set('[@metadata][doc_id]', event.get('mesure_id'))
  [event]
end
