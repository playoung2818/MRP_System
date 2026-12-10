"""Shared page header for workspace sub pages (Quotation Lookup, Item Info, Purchase Orders).

Just the NTA MRP logo and title, linking home, as on the homepage. Presentation only.
"""


def workspace_nav(current: str = "") -> str:
    """Return the header HTML. ``current`` is accepted for call-site compatibility and unused.

    Plain HTML with no Jinja syntax, so it can be concatenated into template strings.
    """
    return (
        '<header class="workspace-nav"><div class="workspace-nav-inner">'
        '<a class="workspace-brand" href="/" aria-label="NTA MRP home">'
        '<img class="workspace-logo" src="/static/robot.svg?v=1" alt="" width="32" height="32">'
        '<span><strong>NTA MRP</strong><small>Operations workspace</small></span></a>'
        '</div></header>'
    )
