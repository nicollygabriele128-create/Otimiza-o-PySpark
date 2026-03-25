# ⚡ Otimização de Processamento com PySpark

Este projeto demonstra a aplicação de técnicas avançadas de otimização em pipelines de Big Data utilizando Apache Spark. O foco principal é a redução do tempo de execução e do consumo de recursos através da manipulação estratégica de partições e planos de execução.

## 🎯 Objetivos do Projeto
* Consolidar dados de vídeos e comentários (formato Parquet).
* Comparar diferentes métodos de Join (SQL vs. Spark DataFrame API).
* Implementar otimizações de performance para reduzir o custo computacional.

## 🛠️ Técnicas de Otimização Aplicadas
Para extrair o máximo de performance do cluster Spark, foram utilizadas as seguintes estratégias:

1. **Seleção de Colunas (Projection Pushdown):** Utilizamos `.select()` para carregar apenas as colunas necessárias, reduzindo o volume de dados na memória.
2. **Filtragem Antecipada (Predicate Pushdown):** Filtramos registros irrelevantes (ex: vídeos sem likes) antes do Join.
3. **Repartition & Coalesce:** * **Repartition:** Utilizado para equilibrar os dados entre os workers e evitar o problema de "Data Skew" durante o Join.
   * **Coalesce:** Aplicado antes da escrita final para reduzir o número de ficheiros de saída e otimizar o armazenamento.
4. **Análise de Plano de Execução:** Uso do método `.explain()` para auditar como o Spark Catalyst Optimizer interpreta as queries.

## 📂 Estrutura de Saída
O resultado final é exportado no formato **Parquet com compressão Snappy**, garantindo um excelente equilíbrio entre taxa de compressão e velocidade de leitura.

* **Destino:** `join-videos-comments-otimizado/`

---
**Projeto integrante do portfólio de Nicolly Gabriele** *Foco em Engenharia de Dados e Eficiência de Processamento.*