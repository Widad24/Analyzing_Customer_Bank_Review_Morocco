import pandas as pd
import gensim
from gensim import corpora
from nltk.tokenize import word_tokenize
import nltk
from nltk.corpus import stopwords
from nltk.stem import WordNetLemmatizer
from sqlalchemy import create_engine
from collections import Counter

# Télécharger les ressources NLTK une seule fois
nltk.download('punkt')
nltk.download('stopwords')
nltk.download('wordnet')

# Initialiser le Lemmatizer
lemmatizer = WordNetLemmatizer()

# Connexion à PostgreSQL
engine = create_engine("postgresql://bank_user:bank_user@localhost/reviews_bank")

# Charger les avis nettoyés
df = pd.read_sql_query("SELECT id, reviews_text FROM sentiment_analysis", engine)

# Stopwords personnalisés
stop_words = set(stopwords.words('french'))
custom_stopwords = stop_words.union({
    "cest", "jai", "tres", "plus", "fait", "a", "si", "cette", "toujours", "très", "faire",
    "clients", "bien", "tous", "merci", "comme", "jamais", "nul", "bon", "sans", "bonne",
    "mauvais", "remercions", "avis", "plaisir", "meilleur", "ni", "tout", "pu", "pire",
    "client", "mauvaise", "manque", "offrir", "aucune", "répond", "contacter", "répondre",
    "mieux", "rien", "bonjour"
})

# Fonction de prétraitement
def preprocess(text):
    tokens = word_tokenize(text.lower())
    tokens = [word for word in tokens if word.isalpha() and word not in custom_stopwords]
    lemmatized_tokens = [lemmatizer.lemmatize(word) for word in tokens]
    return lemmatized_tokens

# Appliquer le prétraitement
df['tokens'] = df['reviews_text'].apply(preprocess)

# Créer dictionnaire et corpus
dictionary = corpora.Dictionary(df['tokens'])
dictionary.filter_extremes(no_below=3, no_above=0.6)
corpus = [dictionary.doc2bow(text) for text in df['tokens']]

# Entraîner le modèle LDA
lda_model = gensim.models.LdaMulticore(corpus, num_topics=7, id2word=dictionary, passes=10)

# Mots-clés par topic
topic_keywords = {}
for i in range(lda_model.num_topics):
    keywords = [word.split('*')[1].replace('"', '').strip() for word in lda_model.print_topic(i).split(' + ')]
    topic_keywords[i] = ", ".join(keywords[:6])

# Étiquettes manuelles
topic_labels = {
    0: "Opérations bancaires",
    1: "Service Client",
    2: "Réclamation",
    3: "Satisfaction",
    4: "Produit",
    5: "Tarification",
    6: "Accessibilité"
}

# Déterminer le topic dominant pour chaque avis
topic_ids = []
topic_names = []
for i, row in df.iterrows():
    topic_distribution_doc = lda_model.get_document_topics(dictionary.doc2bow(row['tokens']))
    dominant_topic = max(topic_distribution_doc, key=lambda x: x[1])[0]
    topic_ids.append(dominant_topic)
    topic_names.append(topic_labels.get(dominant_topic, f"Topic {dominant_topic}"))

# Ajouter la colonne topic_label à df
df['topic_id'] = topic_ids
df['topic_label'] = topic_names

# Mettre à jour la table sentiment_analysis en ajoutant la colonne topic_label
with engine.connect() as connection:
    # Vérifier si la colonne existe déjà
    result = connection.execute("SELECT column_name FROM information_schema.columns WHERE table_name='sentiment_analysis' AND column_name='topic_label'")
    if result.fetchone() is None:
        # Ajouter la colonne
        connection.execute("ALTER TABLE sentiment_analysis ADD COLUMN topic_label TEXT")

    # Mettre à jour chaque ligne avec le topic_label
    for i, row in df.iterrows():
        connection.execute(
            "UPDATE sentiment_analysis SET topic_label = %s WHERE id = %s",
            (row['topic_label'], row['id'])
        )

print("✅ La colonne topic_label a été ajoutée et remplie avec succès dans la table sentiment_analysis.")
