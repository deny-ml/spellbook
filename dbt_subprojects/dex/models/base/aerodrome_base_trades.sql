{{ config(
    alias = 'trades',
    partition_by = ['block_date'],
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    unique_key = ['block_date', 'blockchain', 'project', 'version', 'tx_hash', 'evt_index', 'trace_address'],
    post_hook='{{ expose_spells(\'["base"]\', "project", "aerodrome", \'["deny-ml"]\') }}'
) }}

WITH raw_aerodrome_swaps AS (
    SELECT 
        evt_block_time AS block_time,
        evt_tx_hash AS tx_hash,
        evt_index,
        contract_address AS project_contract_address,
        "sender",
        "to",
        "amount0In",
        "amount1In",
        "amount0Out",
        "amount1Out"
    FROM {{ source('aerodrome_base', 'Router_evt_Swap') }}
    {% if is_incremental() %}
    WHERE evt_block_time >= date_trunc("day", now() - interval '1 week')
    {% endif %}
),

standardized_trades AS (
    SELECT
        'base' AS blockchain,
        'aerodrome' AS project,
        '1' AS version,
        DATE_TRUNC('day', s.block_time) AS block_date,
        s.block_time,
        s.tx_hash,
        s.evt_index,
        s."sender" AS tx_from,
        s."to" AS tx_to,
        
        CASE WHEN s."amount0In" > 0 THEN s."amount0In" ELSE s."amount1In" END AS token_sold_amount_raw,
        CASE WHEN s."amount0Out" > 0 THEN s."amount0Out" ELSE s."amount1Out" END AS token_bought_amount_raw

    FROM raw_aerodrome_swaps s
)

SELECT * FROM standardized_trades;