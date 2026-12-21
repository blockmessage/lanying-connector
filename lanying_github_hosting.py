"""GitHub credentials for server-managed sites and private material repositories."""
import os
import re


def legacy_org():
    return os.getenv('GITHUB_HOSTING_ORG', '')


def configured_org(owner):
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9-]{0,38}', owner):
        return ''
    for org in (legacy_org(), os.getenv('SEENICAL_GITHUB_HOSTING_ORG', '')):
        if org and owner.lower() == org.lower():
            return org
    return ''


def token_for(owner):
    """An existing repository always uses its own organization, never the default for new ones."""
    org = configured_org(owner)
    if not org:
        return ''
    key = 'GITHUB_HOSTING_TOKEN' if org == legacy_org() else 'SEENICAL_GITHUB_HOSTING_TOKEN'
    return os.getenv(key, '').strip()


def creation_org(seenical):
    org = legacy_org()
    if seenical:
        target = os.getenv('SEENICAL_GITHUB_HOSTING_ORG', '')
        if target or os.getenv('SEENICAL_GITHUB_HOSTING_TOKEN'):
            if target.lower() == org.lower():
                return ''
            org = target
    return org if token_for(org) else ''
