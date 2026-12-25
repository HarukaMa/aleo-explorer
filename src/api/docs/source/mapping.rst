
Mapping API
=================

.. note::
   Mapping API endpoints will refuse to return data if the node is not in sync with the network. If you still want
   the result, add ``?outdated=1`` parameter to the request. Please note the info returned will be outdated and needs to
   be handled with caution.

.. _mapping-get-value:

Get Mapping Value
-----------------

.. http:get:: /v3/mapping/get_value/(program_id)/(mapping_id)/(key)

   :query height: (optional) retrieve data at a specific block height. Mutually exclusive with ``time``.
   :query time: (optional) retrieve data at a specific time. Accepts a number as unix epoch, or a string in ISO 8601 format. Mutually exclusive with ``height``.
   :>json int height: block height of the data.
   :>json int timestamp: block timestamp.
   :>json str value: value of the requested key in the mapping.

   Get the mapping value, given the program ID, mapping name and key. Optionally, the value at specified height or time.

   The value will be ``null`` if the key doesn't exist in the mapping.

   .. versionchanged:: 3
      Added ``height`` and ``time`` query parameters, so it's now possible to get the value at a specific block height or time.
      Note the return format has changed to include the ``height`` and ``timestamp`` fields with v3.
      Earlier versions of the API will return only the value (not changed).

   **Example request**:

   .. sourcecode:: http

      GET /v3/mapping/get_value/credits.aleo/account/aleo1rhgdu77hgyqd3xjj8ucu3jj9r2krwz6mnzyd80gncr5fxcwlh5rsvzp9px HTTP/1.1
      Host: api.aleoscan.io

   **Example response**:

   .. sourcecode:: http

      HTTP/1.1 200 OK
      Content-Type: application/json

      "30000000u64"

   **Example error response**:

   .. sourcecode:: http

      HTTP/1.1 404 Not Found
      Content-Type: application/json

      {
          "error": "Mapping not found"
      }

   :statuscode 200: no error
   :statuscode 400: invalid mapping / key name
   :statuscode 404: program / mapping not

List Mappings in Program
------------------------

.. http:get:: /v1/mapping/list_program_mappings/(program_name)

   List all mappings in a program.

   .. tip::
      Equivalent snarkOS API: ``/mainnet/program/{programName}/mappings``

   **Example request**:

   .. sourcecode:: http

      GET /v1/mapping/list_program_mappings/credits.aleo HTTP/1.1
      Host: api.aleoscan.io

   **Example response**:

   .. sourcecode:: http

      HTTP/1.1 200 OK
      Content-Type: application/json

      [
          "committee",
          "bonded",
          "unbonding",
          "account"
      ]

   :statuscode 200: no error
   :statuscode 404: program not found

.. _mapping-list-all-values:

List All Values in Mapping
--------------------------

.. http:get:: /v3/mapping/list_program_mapping_values/(program_id)/(mapping_id)

   :query height: (optional) retrieve data at a specific block height. Mutually exclusive with ``time``.
   :query time: (optional) retrieve data at a specific time. Accepts a number as unix epoch, or a string in ISO 8601 format. Mutually exclusive with ``height``.
   :query count: (optional) number of values to return (default: 50, max: 100)
   :query cursor: (optional) opaque cursor for pagination
   :>json int height: block height of the returned snapshot.
   :>json int timestamp: block timestamp of the returned snapshot.
   :>json list result: list of key-value pairs.
   :>json str cursor: opaque cursor for the next page, or ``0`` when there are no more values.

   List all values in a mapping as of a block height or time.

   The response is a consistent snapshot: the first request pins a height (the latest height when neither ``height``
   nor ``time`` is provided) and the ``cursor`` encodes that height together with the position in the mapping.
   To continue pagination, pass the returned ``cursor`` unchanged; the same height is used for every page.
   If ``height`` or ``time`` is also provided with a ``cursor``, the resolved height must match the cursor height,
   otherwise the request is rejected with status 400.

   For ``credits.aleo`` mappings ``committee``, ``bonded`` and ``delegated``, values are sourced from history
   snapshots; the effective snapshot height is reported in the ``height`` field and remains consistent across pages.

   .. versionchanged:: 3
      Added stable snapshot pagination with ``height`` and ``time`` query parameters. The ``cursor`` is now an opaque
      string and the response includes ``height`` and ``timestamp``. Earlier versions return a moving view and are
      kept only for compatibility.

   **Example request**:

   .. sourcecode:: http

      GET /v3/mapping/list_program_mapping_values/credits.aleo/account?count=5 HTTP/1.1
      Host: api.aleoscan.io

   **Example response**:

   .. sourcecode:: http

      HTTP/1.1 200 OK
      Content-Type: application/json

      {
          "result": [
              {
                  "key": "aleo1ldtk5svxnglkcd59j5uf5n4uj6mtaavg03tqtsvvhpd3mr889vyqvh8wnp",
                  "value": "50000000u64"
              }
          ],
          "cursor": "30000000:123456789field",
          "height": 30000000,
          "timestamp": 1710000000
      }

   :statuscode 200: no error
   :statuscode 400: invalid cursor, cursor height mismatch, or invalid height / time
   :statuscode 404: program / mapping not found

.. _mapping-get-key-count:

Get Mapping Key Count
---------------------

.. http:get:: /v2/mapping/get_key_count/(program_id)/(mapping_id)

   Get the number of keys in a mapping.

   **Example request**:

   .. sourcecode:: http

      GET /v2/mapping/get_key_count/credits.aleo/account HTTP/1.1
      Host: api.aleoscan.io

   **Example response**:

   .. sourcecode:: http

      HTTP/1.1 200 OK
      Content-Type: application/json

      115448

   :statuscode 200: no error
   :statuscode 404: program / mapping not found