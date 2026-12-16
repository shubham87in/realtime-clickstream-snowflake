{{ config(enabled=var('enable_incremental_path', false)) }}
-- Both paths share the session and funnel logic, so on the same data they must agree day by day.
-- (After a replay of late arrivals they can drift if the lookback is shorter than the lateness;
-- scripts/replay_late_arrivals.py measures that drift.)
{%- set steps = var('funnel_steps') %}
with full_path as (
    select session_date, sessions{% for s in steps %}, {{ s }}_sessions{% endfor %} from {{ ref('fct_funnel_daily') }}
),
incr_path as (
    select session_date, sessions{% for s in steps %}, {{ s }}_sessions{% endfor %} from {{ ref('fct_funnel_daily_incr') }}
)
select coalesce(f.session_date, i.session_date) as session_date
from full_path as f
full outer join incr_path as i on f.session_date = i.session_date
where f.session_date is null
   or i.session_date is null
   or f.sessions <> i.sessions
{%- for s in steps %}
   or f.{{ s }}_sessions <> i.{{ s }}_sessions
{%- endfor %}
