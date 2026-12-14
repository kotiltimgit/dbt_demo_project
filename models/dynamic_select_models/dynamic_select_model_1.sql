{{
    config(
        pre_hook='{{ test_audit() }}'
    )
}}
{{test_sample_macro(model)}}
select 1 as id