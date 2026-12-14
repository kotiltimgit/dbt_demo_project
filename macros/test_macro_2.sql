{% macro stalecheck_via_timetravel(
    model='DEV.ODS_COMMON.COMPANY',
    timestamp_column = 'RECORD_ACTIVE_END_TS',
    hours_back=24,
    where=none,
    strictly_greater=true,            
    min_increment_seconds=1,        
    require_past=false                
) %}
 
{# Guard: Snowflake only #}
{% if target.type != 'snowflake' %}
  {{ exceptions.raise_compiler_error('stale_via_timetravel test only supports Snowflake (uses AT (OFFSET => ...)).') }}
{% endif %}
 
{# Compute seconds back for Snowflake OFFSET #}
{% set seconds_back = (hours_back | int) * 60 * 60 %}
 
with current_max as (
    select
        max({{ timestamp_column }}) as current_max
    from {{ model }}
    {% if where %} where {{ where }} {% endif %}
),
past_max as (
    select
        max({{ timestamp_column }}) as past_max
    from {{ model }} at (offset => -{{ seconds_back }})
    {% if where %} where {{ where }} {% endif %}
),
eval as (
    select
        current_max,
        past_max,
        case
            when past_max is null then case when {{ 'true' if require_past else 'false' }} then 0 else 1 end
            when current_max is null then 0
            when datediff('second', past_max, current_max) >= {{ 'greatest(' ~ min_increment_seconds ~ ', 1)' if strictly_greater else min_increment_seconds }} then 1
            else 0
        end as ok
    from current_max cross join past_max
)
 
-- dbt tests return rows to indicate failures
select
  current_max,
  past_max,
  {{ seconds_back }} as seconds_back_checked,
  {{ timestamp_column }} as timestamp_column_checked,
  {{ model }} as relation_checked,
  {% if where %}  
  {% set var_test = where | replace("'", "''") %}
  '{{ var_test }}' as predicate_used,
  {% else %} null as predicate_used,
  {% endif %}
  {% if strictly_greater %} '>' {% else %} '>=' {% endif %} as comparison,
  {{ min_increment_seconds }} as min_increment_seconds_required
from eval
where ok = 0
 
{% endmacro %}

{% macro test_sample_macro(model) %}

    {{ return(model) }}
{% endmacro %}