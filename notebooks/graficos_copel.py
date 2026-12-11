# Databricks notebook source
# MAGIC %md
# MAGIC # Gráficos COPEL: interrupções de energia no Paraná
# MAGIC
# MAGIC Visualizações das tabelas **gold** (e do histórico de contingência da **silver**) geradas pelo job `copel_emergencias`.
# MAGIC
# MAGIC | Gráfico | Origem |
# MAGIC | --- | --- |
# MAGIC | Indicadores do snapshot | `gold.eventos`, `gold.resumo_distrital`, `silver.contingencia` |
# MAGIC | Consumidores afetados e equipes por distrital | `gold.resumo_distrital` |
# MAGIC | Municípios mais atingidos e mapa | `gold.resumo_municipio` |
# MAGIC | Duração e tipo dos eventos | `gold.eventos` |
# MAGIC | Estágio de contingência ao longo do tempo | `silver.contingencia` |
# MAGIC
# MAGIC Filtros: **catalog** (catálogo do Unity Catalog) e **regiao** (TODAS ou uma distrital Copel).
# MAGIC A API só publica interrupções **em andamento**: as durações vão do início até o último snapshot.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bibliotecas

# COMMAND ----------

# MAGIC %pip install -q "plotly>=5.24"

# COMMAND ----------

# Sem dbutils.library.restartPython(): o plotly ainda não foi importado neste processo
# (o pandas já vem no ambiente). No serverless, reiniciar o Python logo após o %pip
# deixa a sessão `spark` sem inicializar quando o notebook roda como job.

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio

# Estilo dos gráficos: superfície branca, grade e eixos discretos, uma cor por série.
AZUL = "#257de0"        # série única (paleta de referência, slot 1)
TEXTO = "#191919"
TEXTO_SEC = "#666666"
GRADE = "#e7e7e7"
EIXO = "#c2c2c2"
SEQUENCIAL = ["#cce3fd", "#84b9f3", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]  # azul claro -> escuro

pio.templates["copel"] = go.layout.Template(
    layout=dict(
        font=dict(family='system-ui, -apple-system, "Segoe UI", sans-serif', color=TEXTO, size=13),
        title=dict(font=dict(size=16, color=TEXTO), x=0, xanchor="left"),
        paper_bgcolor="#ffffff",
        plot_bgcolor="#ffffff",
        colorway=[AZUL],
        xaxis=dict(gridcolor=GRADE, linecolor=EIXO, zerolinecolor=EIXO, tickfont=dict(color=TEXTO_SEC),
                   title=dict(font=dict(color=TEXTO_SEC))),
        yaxis=dict(gridcolor=GRADE, linecolor=EIXO, zerolinecolor=EIXO, tickfont=dict(color=TEXTO_SEC),
                   title=dict(font=dict(color=TEXTO_SEC))),
        hoverlabel=dict(bgcolor="#ffffff", bordercolor=EIXO, font=dict(color=TEXTO)),
        margin=dict(l=10, r=10, t=60, b=10),
        bargap=0.25,
    )
)
pio.templates.default = "copel"


def barras_horizontais(df, valor, categoria, titulo, rotulo_valor, altura=None):
    """Barra horizontal ordenada (maior no topo), com valor rotulado na ponta."""
    df = df.sort_values(valor, ascending=True)
    fig = px.bar(df, x=valor, y=categoria, orientation="h", title=titulo,
                 labels={valor: rotulo_valor, categoria: ""}, text=valor)
    fig.update_traces(marker_color=AZUL, marker_cornerradius=4, texttemplate="%{text:,}",
                      textposition="outside", textfont_color=TEXTO_SEC, cliponaxis=False,
                      hovertemplate=f"%{{y}}<br>{rotulo_valor}: %{{x:,}}<extra></extra>")
    fig.update_layout(height=altura or max(320, 32 * len(df) + 100),
                      xaxis=dict(showgrid=True), yaxis=dict(showgrid=False))
    return fig

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filtros

# COMMAND ----------

dbutils.widgets.text("catalog", "copel", "Catálogo")
catalog = dbutils.widgets.get("catalog")

regioes = ["TODAS"] + sorted(
    r.distrital for r in spark.sql(f"""
        SELECT DISTINCT distrital FROM {catalog}.gold.resumo_distrital WHERE distrital IS NOT NULL
    """).collect()
)
dbutils.widgets.dropdown("regiao", "TODAS", regioes, "Região (distrital)")
regiao = dbutils.widgets.get("regiao")
filtro = "TODAS" if regiao == "TODAS" else regiao
print(f"Catálogo: {catalog} | Região: {filtro}")

# COMMAND ----------

def tabela(nome):
    """Lê uma tabela gold/silver como pandas, aplicando o filtro de região quando houver coluna distrital."""
    df = spark.table(f"{catalog}.{nome}")
    if regiao != "TODAS" and "distrital" in df.columns:
        df = df.filter(df.distrital == regiao)
    return df.toPandas()


eventos = tabela("gold.eventos")
distrital = tabela("gold.resumo_distrital")
municipio = tabela("gold.resumo_municipio")
contingencia = spark.table(f"{catalog}.silver.contingencia").orderBy("data_snapshot").toPandas()

ultimo_snapshot = eventos["data_snapshot"].max() if not eventos.empty else None
print(f"{len(eventos):,} eventos | {len(municipio):,} municípios | último snapshot: {ultimo_snapshot}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Indicadores do snapshot

# COMMAND ----------

contingencia_atual = contingencia.iloc[-1] if not contingencia.empty else None

indicadores = [
    ("Eventos em andamento", f"{len(eventos):,}"),
    ("Consumidores afetados", f"{int(eventos['qtd_consumidores'].sum()):,}"),
    ("Municípios atingidos", f"{len(municipio):,}"),
    ("Equipes alocadas", f"{int(distrital['equipes'].sum()):,}"),
]
if contingencia_atual is not None:
    indicadores.append(("Estágio de contingência (estado)",
                        f"{str(contingencia_atual['nivel']).capitalize()} · {contingencia_atual['percentual']}%"))

cartoes = "".join(
    f"""<div style="flex:1;min-width:160px;padding:14px 16px;border:1px solid rgba(11,11,11,0.10);border-radius:8px;background:#fff">
          <div style="font-size:12px;color:{TEXTO_SEC}">{rotulo}</div>
          <div style="font-size:28px;font-weight:600;color:{TEXTO};margin-top:4px">{valor}</div>
        </div>"""
    for rotulo, valor in indicadores
)
displayHTML(f"""
<div style="font-family:system-ui,-apple-system,'Segoe UI',sans-serif">
  <div style="display:flex;gap:12px;flex-wrap:wrap">{cartoes}</div>
  <div style="font-size:12px;color:{TEXTO_SEC};margin-top:8px">
    Região: {filtro} · snapshot {ultimo_snapshot} (UTC). O estágio de contingência é do estado todo e vem de um painel próprio da Copel,
    por isso não bate com as contagens do mapa de interrupções.
  </div>
</div>
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Por distrital (região Copel)

# COMMAND ----------

barras_horizontais(distrital, "consumidores_afetados", "distrital",
                   f"Consumidores afetados por distrital · {filtro}", "Consumidores afetados").show()

# COMMAND ----------

barras_horizontais(distrital, "equipes", "distrital",
                   f"Equipes de emergência alocadas por distrital · {filtro}", "Equipes").show()

# COMMAND ----------

barras_horizontais(distrital.dropna(subset=["duracao_media_h"]), "duracao_media_h", "distrital",
                   f"Duração média decorrida dos eventos por distrital (h) · {filtro}",
                   "Duração média (h)").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Municípios

# COMMAND ----------

top_municipios = municipio.nlargest(15, "consumidores_afetados")
barras_horizontais(top_municipios, "consumidores_afetados", "municipio",
                   f"15 municípios com mais consumidores afetados · {filtro}", "Consumidores afetados").show()

# COMMAND ----------

mapa = municipio.dropna(subset=["lat", "lon"])
fig = px.scatter_map(
    mapa, lat="lat", lon="lon", size="consumidores_afetados", color="consumidores_afetados",
    color_continuous_scale=SEQUENCIAL, size_max=32, zoom=5.6,
    center={"lat": -24.6, "lon": -51.5}, map_style="carto-positron",
    hover_name="municipio",
    hover_data={"distrital": True, "eventos": True, "consumidores_afetados": ":,",
                "populacao": ":,", "lat": False, "lon": False},
    labels={"consumidores_afetados": "Consumidores afetados", "eventos": "Eventos",
            "populacao": "População", "distrital": "Distrital"},
    title=f"Consumidores afetados por município · {filtro}",
)
fig.update_traces(marker=dict(opacity=0.85))
fig.update_layout(height=620, margin=dict(l=0, r=0, t=60, b=0))
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Eventos

# COMMAND ----------

fig = px.histogram(eventos, x="duracao_decorrida_h", nbins=30,
                   title=f"Eventos por duração decorrida (início até o último snapshot) · {filtro}",
                   labels={"duracao_decorrida_h": "Duração decorrida (h)"})
fig.update_traces(marker_color=AZUL, marker_line=dict(color="#ffffff", width=2),
                  hovertemplate="%{x} h<br>Eventos: %{y:,}<extra></extra>")
fig.update_layout(yaxis_title="Eventos", bargap=0)
fig.add_annotation(text="A API só publica interrupções em andamento: o fim real não é conhecido.",
                   xref="paper", yref="paper", x=0, y=1.06, showarrow=False,
                   font=dict(size=12, color=TEXTO_SEC), xanchor="left")
fig.show()

# COMMAND ----------

por_tipo = (eventos.groupby("tipo_principal", dropna=False)
            .agg(eventos=("id_ocorrencia", "count"), consumidores=("qtd_consumidores", "sum"))
            .reset_index())
por_tipo["tipo_principal"] = por_tipo["tipo_principal"].fillna("(sem tipo)")

barras_horizontais(por_tipo, "eventos", "tipo_principal",
                   f"Eventos por tipo principal · {filtro}", "Eventos").show()

# COMMAND ----------

barras_horizontais(por_tipo, "consumidores", "tipo_principal",
                   f"Consumidores afetados por tipo principal · {filtro}", "Consumidores afetados").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estágio de contingência ao longo do tempo (estado todo)

# COMMAND ----------

if len(contingencia) < 2:
    print(f"Só há {len(contingencia)} snapshot(s) de contingência: o histórico aparece conforme o job acumula coletas.")
else:
    fig = px.line(contingencia, x="data_snapshot", y="percentual", markers=True,
                  title="Percentual do estágio de contingência da Copel por snapshot",
                  labels={"data_snapshot": "Snapshot (UTC)", "percentual": "Percentual do estágio (%)"},
                  hover_data={"nivel": True, "emergencias": ":,", "consumidores": ":,", "equipes": True})
    fig.update_traces(line=dict(color=AZUL, width=2), marker=dict(size=8, color=AZUL,
                                                                  line=dict(color="#ffffff", width=2)))
    fig.update_layout(hovermode="x unified", height=420)
    fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Histórico: duração real das interrupções
# MAGIC
# MAGIC O fim de cada interrupção é a coleta em que ela sumiu da API (a Copel não publica o fim).
# MAGIC As médias usam só eventos encerrados com fim conhecido em até 30 minutos.

# COMMAND ----------

diario = (spark.table(f"{catalog}.gold.indicadores_diarios")
          .groupBy("dia").sum("eventos").withColumnRenamed("sum(eventos)", "eventos")
          .orderBy("dia").toPandas())
fig = px.line(diario, x="dia", y="eventos", markers=True,
              title="Eventos por dia de início (horário de Brasília)",
              labels={"dia": "Dia", "eventos": "Eventos"})
fig.update_traces(line=dict(color=AZUL, width=2), marker=dict(size=8, color=AZUL, line=dict(color="#ffffff", width=2)))
fig.update_layout(hovermode="x unified", height=380)
fig.show()

# COMMAND ----------

historico = tabela("gold.historico_eventos")
encerrados = historico[historico["encerrada"] & (historico["precisao_fim_min"] <= 30)]
duracao = (encerrados.groupby("distrital", dropna=False)["duracao_h"].mean().round(1)
           .reset_index().rename(columns={"duracao_h": "duracao_media_h"}))
barras_horizontais(duracao, "duracao_media_h", "distrital",
                   f"Duração média real das interrupções encerradas por distrital (h) · {filtro}",
                   "Duração média (h)").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabelas (dados dos gráficos)

# COMMAND ----------

display(distrital)

# COMMAND ----------

display(top_municipios)
