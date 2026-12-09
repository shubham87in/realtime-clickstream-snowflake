-- An ordered funnel can never have more sessions at a later step than at an earlier one.
{%- set steps = var('funnel_steps') %}
select session_date
from {{ ref('fct_funnel_daily') }}
where 1 = 0
{%- for step in steps[1:] %}
   or {{ step }}_sessions > {{ steps[loop.index0] }}_sessions
{%- endfor %}
