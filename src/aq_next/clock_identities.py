"""Identities of the trusted Windows NTP samples this product can hold.

The runtime clock registry (``aq_next.paper_runtime_resources._CLOCK_SOURCES``)
can bind an account to more than one Windows Time Service source.  Any code
that means "this reading came from a trusted NTP sample" has to accept the
whole set: comparing against a single host name made accounts bound to the
mainland-reachable source unable to produce phase evidence.

This module deliberately imports nothing.  ``aq_next.data.paper_phase_source_archive``
is kept free of package imports so it can be loaded in isolation, and it needs
these names.
"""

WINDOWS_NTP_TIME_WINDOWS_COM = "WINDOWS_NTP_TIME_WINDOWS_COM@1"
WINDOWS_NTP_TIME_CLOUDFLARE_COM = "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
WINDOWS_NTP_TIME_ALIYUN_COM = "WINDOWS_NTP_TIME_ALIYUN_COM@1"

TRUSTED_WINDOWS_NTP_PROVIDER_IDS = frozenset(
    {
        WINDOWS_NTP_TIME_WINDOWS_COM,
        WINDOWS_NTP_TIME_CLOUDFLARE_COM,
        WINDOWS_NTP_TIME_ALIYUN_COM,
    }
)


def is_trusted_ntp_origin(origin: object) -> bool:
    """Whether ``origin`` names a trusted Windows NTP sample."""
    return type(origin) is str and origin in TRUSTED_WINDOWS_NTP_PROVIDER_IDS
