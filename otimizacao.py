# Importações necessárias
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# Iniciando a sessão Spark
spark = SparkSession.builder \
    .appName("OtimizacaoSpark") \
    .getOrCreate()

# 1 e 2. Leitura dos arquivos Parquet
df_video = spark.read.parquet("data/videos-preparados.snappy.parquet")
df_comments = spark.read.parquet("data/videos-comments-tratados.snappy.parquet")

# 3. Criação de tabelas temporárias para uso com SQL
df_video.createOrReplaceTempView("view_video")
df_comments.createOrReplaceTempView("view_comments")

# 4. Join das tabelas utilizando spark.sql
join_video_comments = spark.sql("""
    SELECT v.*, c.Comment, c.Sentiment 
    FROM view_video v 
    INNER JOIN view_comments c ON v.`Video ID` = c.`Video ID`
""")

# 5. Utilizando Repartition e Coalesce para otimização de processamento
# Repartition: Redistribui os dados entre os nós para paralelizar o Join
df_video_rep = df_video.repartition(10, "Video ID")
df_comments_rep = df_comments.repartition(10, "Video ID")

join_rep = df_video_rep.join(df_comments_rep, "Video ID")

# Coalesce: Reduz o número de partições antes de salvar, evitando arquivos pequenos demais
join_final_rep = join_rep.coalesce(1)

# 6. Uso do EXPLAIN e Join Otimizado 
print("--- Plano de Execução Simples ---")
join_video_comments.explain()

print("\n--- Plano de Execução com Repartition ---")
join_final_rep.explain()

# ETAPA 6 e 7: Join e Filter Otimizados com Comentários Explicativos
# Ações Realizadas:
# - Selecionamos apenas as colunas necessárias (.select) para reduzir o tráfego de rede (Shuffling)
# - Aplicamos um filtro (.filter) antes do join para reduzir o volume de dados processados
# - Usamos repartition pela chave do Join para garantir que os dados relacionados estejam no mesmo nó
df_video_optimized = df_video.select("Video ID", "Title", "Keyword", "Likes") \
                             .filter(col("Likes") > 0) \
                             .repartition("Video ID")

df_comments_optimized = df_comments.select("Video ID", "Comment", "Sentiment") \
                                   .repartition("Video ID")

# Realizando o Join com  dos dados (apenas colunas úteis)
join_otimizado = df_video_optimized.join(df_comments_optimized, "Video ID")

# 7. Salvando o resultado otimizado no formato Parquet
# Ação: usamos coalesce(1) para gerar um arquivo final único organizado
join_otimizado.coalesce(1).write.mode("overwrite").parquet("join-videos-comments-otimizado")

print("\nOtimização concluída e arquivo salvo com sucesso!")