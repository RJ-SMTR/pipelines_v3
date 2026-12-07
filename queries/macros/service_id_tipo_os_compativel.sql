{#
    Indica se o calendário do GTFS (service_id) vale para o tipo de OS.
    Calendários do Plano Verão: *_VERAO vale só para a OS de Verão e
    *_REG_VERAO só para as demais OS. Os outros calendários valem para todas.
#}
{% macro service_id_tipo_os_compativel(service_id, tipo_os) %}
    case
        when regexp_contains({{ service_id }}, r"^[USDF]_VERAO$")
        then {{ tipo_os }} = "Verão"
        when ends_with({{ service_id }}, "_REG_VERAO")
        then {{ tipo_os }} != "Verão"
        else true
    end
{% endmacro %}
