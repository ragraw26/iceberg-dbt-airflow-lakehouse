{#- Classify a month-over-month MRR change. Kept as a macro so the rules live in
    one place and are covered by the unit tests on fct_mrr_monthly. -#}
{% macro mrr_movement(mrr, prev_mrr, max_prior_mrr) -%}
    case
        when {{ prev_mrr }} = 0 and {{ mrr }} > 0 and {{ max_prior_mrr }} = 0 then 'new'
        when {{ prev_mrr }} = 0 and {{ mrr }} > 0                              then 'reactivation'
        when {{ prev_mrr }} > 0 and {{ mrr }} = 0                              then 'churn'
        when {{ mrr }} > {{ prev_mrr }}                                        then 'expansion'
        when {{ mrr }} < {{ prev_mrr }}                                        then 'contraction'
        else 'retained'
    end
{%- endmacro %}
