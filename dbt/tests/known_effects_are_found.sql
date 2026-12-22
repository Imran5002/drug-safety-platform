{{ config(enabled=var('full_data', true)) }}
-- If most well-known side effects stop being flagged, something upstream has broken
select avg(is_flagged::int) as share_found
from {{ ref('signal_validation') }} where is_known_effect
having avg(is_flagged::int) < 0.8
