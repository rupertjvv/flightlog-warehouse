{#
data_tests.sql - Two generic data checks that dbt core does not ship with.

dbt core has unique, not_null, accepted_values and relationships. These cover
the range and multi-column checks without adding a package. Each returns the
rows that break it, so an empty result is a pass.

 - within_range() finds values below a minimum or above a maximum
 - unique_together() finds repeated combinations of several columns

Author: Rupert
#}

{# Rupert - Created function, finds non-null values outside the given bounds, either of which can be left out #}
{% test within_range(model, column_name, min_value=none, max_value=none) %}
select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
  and (
    {{ column_name ~ ' < ' ~ min_value if min_value is not none else 'false' }}
    or {{ column_name ~ ' > ' ~ max_value if max_value is not none else 'false' }}
  )
{% endtest %}

{# Rupert - Created function, finds combinations of the given columns that appear more than once #}
{% test unique_together(model, columns) %}
select {{ columns | join(', ') }}, count(*) as copies
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
