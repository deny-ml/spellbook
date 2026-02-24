{{ config(
    alias = 'supply',
    partition_by = ['block_date'],
    materialized = 'incremental',
    file_format = 'delta',
    incremental_strategy = 'merge',
    unique_key = ['block_date', 'blockchain', 'project', 'version', 'tx_hash', 'evt_index', 'trace_address'],
    post_hook='{{ expose_spells(\'["arbitrum"]\', "project", "radiant", \'["deny-ml"]\') }}'
) }}

WITH raw_radiant_deposits AS (
    SELECT 
        evt_block_time AS block_time,
        evt_tx_hash AS tx_hash,
        evt_index,
        contract_address AS project_contract_address,
        reserve AS token_address,
        user AS depositor,
        amount AS raw_amount
    FROM {{ source('radiant_v2_arbitrum', 'Pool_evt_Supply') }}
    {% if is_incremental() %}
    WHERE evt_block_time >= date_trunc("day", now() - interval '1 week')
    {% endif %}
),

standardized_supply AS (
    SELECT
        'arbitrum' AS blockchain,
        'radiant' AS project,
        '2' AS version,
        DATE_TRUNC('day', d.block_time) AS block_date,
        d.block_time,
        d.tx_hash,
        d.evt_index,
        d.token_address,
        d.depositor AS tx_from,
        d.project_contract_address AS tx_to,
        'deposit' AS transaction_type,
        d.raw_amount
    FROM raw_radiant_deposits d
)

SELECT * FROM standardized_supply;