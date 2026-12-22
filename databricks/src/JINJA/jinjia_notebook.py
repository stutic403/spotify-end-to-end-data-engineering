# Databricks notebook source
pip install jinja2

# COMMAND ----------

from jinja2 import Template

# COMMAND ----------

parameters = [
    {
        "table": "spotify_catalog.silver.factStream",
        "alias": "factstream",
        "cols": "factstream.stream_id,factstream.listen_duration"
    },
    {
        "table": "spotify_catalog.silver.dimUser",
        "alias": "user",
        "cols": "user.user_id,user.user_name",
        "condition": "factstream.user_id = user.user_id"
    },
    {
        "table": "spotify_catalog.silver.dimTrack",
        "alias": "track",
        "cols": "track.track_id,track.track_name",
        "condition": "factstream.track_id = track.track_id"
    }
]

# COMMAND ----------

query_txt = """

    SELECT 
        {% for par in parameters %}
            {{ par.cols}} 
                {% if not loop.last %}
                    ,
                {% endif %}
            {% endfor %}
    FROM
        {% for par in parameters %}
            {% if loop.first %}
                {{ par.table }} AS {{ par.alias }}
            {% else %}
        JOIN 
            {{ par.table }} AS {{ par.alias }}
        ON
            {{ par.condition }}
            {% endif %}
        {% endfor %}
"""

# COMMAND ----------

jinja_sql_str = Template(query_txt)
query = jinja_sql_str.render(parameters=parameters)
print(query)

# COMMAND ----------

spark.sql(query).display()

# COMMAND ----------

