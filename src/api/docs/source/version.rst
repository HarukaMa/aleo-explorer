API Version History
===================

This page lists the changes made to the API since its initial release.

The API uses sequential interger version numbers. The current version is v3.

Some endpoints will change in backwards-incompatible ways between versions. The old version will be deprecated
for a period of time before being removed. However, depending on the change, the old version might be removed
immediately.

Changes
-------

v3
^^
* Added history query for :ref:`mapping-get-value` endpoint.
* Added stable height/time snapshot pagination to :ref:`mapping-list-all-values` with an opaque cursor and ``height`` and ``timestamp`` fields in the response.
* Fixed cursor pagination for v2 :ref:`mapping-list-all-values`.
* Limited v1 :ref:`mapping-list-all-values` to mappings with up to 100 values. Larger mappings now return 400 and should use v3.

v2
^^

* Changed :ref:`mapping-list-all-values` to support pagination and used a simpler response format.
* Added :ref:`mapping-get-key-count` endpoint.
* Added :ref:`status` endpoint.
* Added :ref:`address-staking-info` endpoint.
* Added :ref:`address-delegated` endpoint.
* Added :ref:`address-program_id` endpoint.

v1
^^

* Initial release.

