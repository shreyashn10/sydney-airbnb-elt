{% macro require_empty_snapshots() %}
  {% for name in ['host_snapshot', 'listing_snapshot'] %}
    {% set existing = adapter.get_relation(database=target.database, schema='snapshots', identifier=name) %}
    {% if existing is not none %}
      {{ exceptions.raise_compiler_error('Replay needs a fresh database. Existing snapshot preserved: ' ~ name) }}
    {% endif %}
  {% endfor %}
{% endmacro %}
