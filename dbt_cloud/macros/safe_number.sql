{# Only cast bounded, nonnegative decimal strings. Nested CASE protects the cast. #}
{% macro safe_number(expr, kind='int', ceiling=2147483647) -%}
case when trim({{ expr }}) ~
  {% if kind in ['int', 'bigint'] %}'^[0-9]{1,19}$'
  {% else %}'^[0-9]{1,19}([.][0-9]{1,8})?$'
  {% endif %}
then case when cast(trim({{ expr }}) as numeric) <= {{ ceiling }}
          then cast(trim({{ expr }}) as {{ kind }}) end
end
{%- endmacro %}
