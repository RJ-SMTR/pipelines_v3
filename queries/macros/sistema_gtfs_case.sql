{% macro sistema_gtfs_case(agency_id="agency_id", route_type="route_type") %}
    case
        when
            {{ agency_id }} in ("22005", "22002", "22004", "22003")
            and {{ route_type }} = '700'
        then "SPPO"
        when
            {{ agency_id }} in ("22005", "22002", "22004", "22003")
            and {{ route_type }} = '200'
        then "SPPO Executivo"
        when regexp_contains({{ agency_id }}, r"^[A-Z][0-9]$")
        then "RIO"
        else null
    end
{% endmacro %}
