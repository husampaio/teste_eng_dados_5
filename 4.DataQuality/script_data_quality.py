import requests
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Configurações iniciais
spark = (
    SparkSession.builder
    .appName("Silver_Data_Quality")
    .getOrCreate()
)

# Dicionário com regex, para que possamos adicionar outras expressões para outras tabelas
# Aqui estamos considerando pontos ou vírgulas no nome como inválidos, por exemplos, nome que contém "JR." 
REGEX_CONFIG = {
    "telefone": r"^\([0-9]{2}\)[0-9]{5}-[0-9]{4}$",
    "nome_maiusculo": r"^[A-ZÀ-ÖØ-Þ ]+$"
}

# Dicionário com as informações das tabelas monitoradas, permitindo adicionar novas tabelas
# Esse dicionário poderia ser um arquivo YAML separado, caso tivéssemos muitas tabelas diferentes
TABLE_CONFIG = {
    "tb_cliente": {
        "path": "s3://teste-itau-eng-dados-silver/tb_cliente",
        "chave_primaria": "cod_cliente",
        "regras_formato": {
            "num_telefone_cliente": REGEX_CONFIG["telefone"],
            "nm_cliente": REGEX_CONFIG["nome_maiusculo"]
        },
        "regras_dominio": {
            "tp_pessoa": ["PF", "PJ"]
        }
    }
}


# Unicidade:
# Aqui avaliaremos a unicidade da coluna cod_cliente, considerando que ela deva ser única na tabela Silver
# Os casos em que a coluna possa estar nula também estão contemplados, 100% significa que todos os valores são únicos e não nulos
# Poderíamos em outros casos avaliar a unicidade de linhas completas, para tabelas que não possuem chaves únicas
def validar_unicidade(df, chave_primaria):

    total_registros = df.count()

    if total_registros == 0:
        return 0.0

    registros_invalidos = (
        df.groupBy(chave_primaria)
        .count()
        .filter(F.col(chave_primaria).isNull() | (F.col("count") > 1))
        .agg(F.sum("count"))
        .first()[0] or 0
    )

    registros_validos = total_registros - registros_invalidos

    return round((registros_validos / total_registros) * 100, 2)


# Validade:
# Aqui estamos considerando as regras de formatação usadas anteriormente, nomes com letras maiúsculas e telefone no formato (NN)NNNNN-NNNN
# Adicionando uma validação de domínio para verificar se a coluna tp_pessoa contém apenas os valores "PF" ou "PJ"
# Outras validações de domínio e formato poderiam ser adicionadas, para isso bastaria alterar o dicionário inicial
def validar_formato(df, regras_formato):

    resultados = []

    for coluna, regex in regras_formato.items():
        total_validos = (df.filter(F.col(coluna).isNotNull() & F.col(coluna).rlike(regex)).count())
        total_nao_nulos = (df.filter(F.col(coluna).isNotNull()).count())

        if total_nao_nulos == 0:
            resultados.append(0.0)
        else:
            resultados.append(round((total_validos / total_nao_nulos) * 100, 2))

    # Aqui retornamos 100 dada a possibilidade de não termos regras de formato em alguma tabela
    if not resultados:
        return 100.0

    return round(sum(resultados) / len(resultados),2)


def validar_dominio(df, regras_dominio):

    resultados = []

    for coluna, valores_validos in regras_dominio.items():

        total_validos = df.filter(F.col(coluna).isin(valores_validos)).count()
        total_nao_nulos = (df.filter(F.col(coluna).isNotNull()).count())

        if total_nao_nulos == 0:
            resultados.append(0.0)
        else:
            resultados.append(round((total_validos / total_nao_nulos) * 100, 2))

    # Aqui retornamos 100 dada a possibilidade de não termos regras de dominio em alguma tabela
    if not resultados:
        return 100.0

    return round(sum(resultados) / len(resultados),2)


# Completude:
# Aqui validaremos a completude da tabela completa e também por coluna, de forma a exibir quais colunas não estão completas
# Não necessariamente isso se aplicaria a todas as tabelas, dado que existem casos em que valores nulos são válidos e necessários
# Aqui vamos partir do princípio de que espera-se que essa tabela tenha todas as colunas completas
def validar_completude(df):

    total_registros = df.count()
    colunas = df.columns
    total_cells = total_registros * len(colunas)

    if total_cells == 0:
        return 0.0, {}

    completude_colunas = {}
    celulas_nao_nulas = 0

    for coluna in colunas:
        contagem_nao_nulos = (df.filter(F.col(coluna).isNotNull()).count())
        celulas_nao_nulas += contagem_nao_nulos
        completude = round((contagem_nao_nulos / total_registros) * 100,2)

        if completude < 100:
            completude_colunas[coluna] = completude

    completude_geral = round((celulas_nao_nulas / total_cells) * 100,2)

    return completude_geral, completude_colunas


# Gerando um dataframe com os percentuais avaliados para cada dimensão escolhida
# Poderiam ser incluídas avaliações para Tempestividade e Consistência também
# Para tempestividade uma alternativa é avaliar o histórico de commits do delta log (se a tabela for delta) e comparar a frequência de atualização observada com a frequência esperada
# Outra opção seria comparar o valor de uma coluna com o horário de execução com o maior valor de uma coluna de referência de data do próprio dado
# Dessa forma conseguiríamos saber se o SLA definido está sendo cumprido e se os dados inseridos são recentes
# Para a dimensão de Consistência poderíamos fazer um teste gerando a mesma tabela novamente sobre o mesmo conjunto de dados da camada bronze
# Comparando as duas tabelas geradas, linha por linha podemos diagnosticar falta de consistência e determinismo.

resultados = []
horario_avaliacao = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

for nome_tabela, config in TABLE_CONFIG.items():

    # Leitura da tabela Silver no S3
    df = (spark.read.format("parquet").load(config["path"]))

    # Percentuais das dimensões de data quality selecionadas
    total_registros = df.count()
    unicidade = validar_unicidade(df,config["chave_primaria"])
    validade_formato = validar_formato(df,config["regras_formato"])
    validade_dominio = validar_dominio(df,config["regras_dominio"])
    completude_geral, colunas_incompletas = (validar_completude(df))

    # Resultados finais
    resultados.append({
        "nome_tabela": nome_tabela,
        "horario_avaliacao": horario_avaliacao,
        "percentual_unicidade": unicidade,
        "percentual_validade_formato": validade_formato,
        "percentual_validade_dominio": validade_dominio,
        "percentual_completude_geral": completude_geral,
        "colunas_incompletas": str(colunas_incompletas)
    })

    print(f"Avaliação concluída: {nome_tabela}")

# DataFrame final com os resultados de todas as tabelas
df_quality = spark.createDataFrame(resultados)

# Aqui apenas uma demonstração de que poderia ser configurado um webhook para receber o relatório via Teams sempre que executado
# Apenas uma mensagem simples, sem detalhes de formatação, e pensado para pouquissimas tabelas
# A depender do processo de Data Quality implementado, poderia ser uma tabela própria no Lake, especialmente para construção de dashboards de monitoração
# A ideia geral aqui é que o Data Quality seja um processo visando observabilidade, mas sem afetar a execução dos pipelines principais
# Caso existam tabelas com dados críticos, usados em decisões de crédito, por exemplo, o Data QUality pode ser implementado até dentro do pipeline como forma de segurança

TEAMS_WEBHOOK_URL = "webhook_teams"

rows = df_quality.collect()
message = []

message.append("DATA QUALITY - CAMADA SILVER")
message.append(f"Avaliação: {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}")
message.append("--------------------------------")

for row in rows:
    message.append(f"Tabela: {row['nome_tabela']}")
    message.append(f"Unicidade: {row['percentual_unicidade']}%")
    message.append(f"Validade formato: {row['percentual_validade_formato']}%")
    message.append(f"Validade domínio: {row['percentual_validade_dominio']}%")
    message.append(f"Completude geral: {row['percentual_completude_geral']}%")
    message.append(f"Colunas incompletas: {row['colunas_incompletas']}")
    message.append("--------------------------------")

text_message = "\n".join(message)
payload = {"text": text_message}
response = requests.post(TEAMS_WEBHOOK_URL,json=payload,timeout=30)

response.raise_for_status()
print("Notificação enviada ao Microsoft Teams!")

# Aqui vale ressaltar que a estrutura do código se baseia em poucas tabelas para avaliação 
# Para uma avaliação do data lake completo vale se utilizar de outras estratégias
# Por exemplo a avaliação com leitura da tabela completa poderia ficar restrita a tabelas gold, e ser executada com menor frequência
# Para tabelas Silver, ou para tabelas Gold diariamente, poderia ser feita uma avaliação baseada no Delta Log por exemplo, se esse formato for utilizado
# Como o Delta Log exibe estatísticas das colunas da tabela, ele pode ser usado para calcular completude, colunas com valor único e também tempestividade
# Além disso podemos verificar questões adjacentes, por exemplo excesso de small files ou ausência de um manifest que poderia ser necessário
# Assim avaliaremos indiretamente a dimensão adicional de disponibilidade
