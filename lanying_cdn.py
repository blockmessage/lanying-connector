import os
import sys
import logging
from datetime import datetime
from typing import List
import json
import socket
import ssl
import time

from lanying_domain_proof import ProviderAccountError
from alibabacloud_cdn20180510.client import Client as Cdn20180510Client
from alibabacloud_tea_openapi import models as open_api_models
from alibabacloud_cdn20180510 import models as cdn_20180510_models
from alibabacloud_tea_util import models as util_models
from Tea.exceptions import RetryError, UnretryableException
from requests import exceptions as request_errors
from urllib3 import exceptions as pool_errors
from urllib3.util.ssl_match_hostname import CertificateError as HostnameVerificationError

def test():
    pass

def create_client() -> Cdn20180510Client:
    access_key = os.environ.get('ALIBABA_CLOUD_CDN_ACCESS_KEY_ID')
    secret = os.environ.get('ALIBABA_CLOUD_CDN_ACCESS_KEY_SECRET')
    if not access_key or not secret:
        raise PermissionError('Missing CDN credentials')
    config = open_api_models.Config(access_key_id=access_key, access_key_secret=secret)
    config.endpoint = f'cdn.aliyuncs.com'
    return Cdn20180510Client(config)

def error_code(error):
    code = getattr(error, 'code', None)
    if not code and error.args and isinstance(error.args[0], dict):
        code = error.args[0].get('code')
    return code or ''


def http_status(error):
    data = getattr(error, 'data', None)
    return str(getattr(error, 'statusCode', None) or (data.get('statusCode') if isinstance(data, dict) else ''))


def provider_notice(error):
    code = error_code(error).lower()
    if code == 'accountexception':
        return 'domain_provider_account_exception'
    if (isinstance(error, PermissionError) or code in ('forbidden', 'forbidden.ram', 'operationdenied', 'nopermission')
            or code.startswith(('invalidaccesskey', 'accessdenied', 'invalidsecuritytoken', 'invalidcredentials',
                                'incompletesignature', 'signaturedoesnotmatch', 'unauthorized'))
            or (not code and http_status(error) == '401')):
        return 'domain_provider_access_denied'
    return None


def raise_provider_error(error):
    notice = provider_notice(error)
    if notice == 'domain_provider_account_exception':
        raise ProviderAccountError from error
    if notice == 'domain_provider_access_denied':
        raise PermissionError from error


def connection_was_not_established(error):
    # Tea retains the transport exception as the context of its RetryError.
    if isinstance(error, UnretryableException):
        error = error.inner_exception
    if isinstance(error, RetryError):
        error = error.__context__
    if isinstance(error, request_errors.ConnectTimeout):
        return True
    if isinstance(error, request_errors.ConnectionError) and error.args:
        error = error.args[0]
    if isinstance(error, pool_errors.MaxRetryError):
        error = error.reason
    if isinstance(error, pool_errors.ProxyError):
        error = error.original_error
    if isinstance(error, pool_errors.SSLError) and error.args:
        error = error.args[0]
    # urllib3 also uses ConnectTimeoutError for NewConnectionError (e.g. DNS).
    return isinstance(error, (pool_errors.ConnectTimeoutError, socket.gaierror, ConnectionRefusedError,
                              ssl.SSLCertVerificationError, HostnameVerificationError))


def add_cdn(domain_name, source_domain, scope='global'):
    logging.info(f"Add cdn | domain_name:{domain_name}, source_domain:{source_domain}, scope:{scope}")
    sending = False
    try:
        client = create_client()
        sources = json.dumps([
            {
                "content": source_domain,
                "type": "domain",
                "priority": "100",
                "port": 443,
                "weight": "100"
            }
        ])
        add_cdn_domain_request = cdn_20180510_models.AddCdnDomainRequest(
            cdn_type='web',
            domain_name=domain_name,
            sources = sources,
            scope = scope
        )
        options = util_models.RuntimeOptions(autoretry=False)
        sending = True
        response = client.add_cdn_domain_with_options(add_cdn_domain_request, options)
        logging.info(f"add_cdn response: {response}")
        return {
            'result': 'ok'
        }
    except Exception as e:
        code = error_code(e)
        logging.warning('CDN domain creation failed | domain=%s code=%s', domain_name, code)
        notice = provider_notice(e)
        if code in ('DomainNotRegistration', 'Domain.BeianInvalid'):
            message = 'domain_not_registration'
        elif code == 'DomainAlreadyExist':
            message = 'domain_name_exist'
        elif notice:
            message = notice
        elif not sending or connection_was_not_established(e):
            message = 'fail_to_create_cdn'
        elif not code or http_status(e).startswith('5') or http_status(e) == '408' or code == 'RequestTimeout':
            message = 'domain_binding_unconfirmed'
        else:
            message = 'fail_to_create_cdn'
        return {'result': 'error', 'message': message}


def check_binding_target(domain_name, source_domain, scope, submitted_at):
    try:
        request = cdn_20180510_models.DescribeCdnDomainDetailRequest(domain_name=domain_name)
        response = create_client().describe_cdn_domain_detail_with_options(
            request, util_models.RuntimeOptions(connect_timeout=2000, read_timeout=4000))
        detail = response.body.get_domain_detail_model
        sources = detail.source_models.source_model if detail and detail.source_models else None
        if not sources or not detail.gmt_created:
            return 'domain_binding_unconfirmed'
        created = datetime.fromisoformat(detail.gmt_created.replace('Z', '+00:00'))
        if (created.timestamp() >= submitted_at and detail.domain_name and detail.domain_name.lower() == domain_name and detail.scope == scope
                and detail.cdn_type == 'web' and len(sources) == 1 and sources[0].type == 'domain'
                and str(sources[0].port) == '443' and sources[0].content
                and sources[0].content.lower().rstrip('.') == source_domain.lower().rstrip('.')):
            return 'matched'
        return 'domain_binding_target_mismatch'
    except Exception as error:
        logging.warning('Could not confirm CDN binding | domain=%s code=%s', domain_name, error_code(error))
        return provider_notice(error) or 'domain_binding_unconfirmed'


def update_cdn_scope(domain_name, scope):
    try:
        create_client().modify_cdn_domain_schdm_by_property(
            cdn_20180510_models.ModifyCdnDomainSchdmByPropertyRequest(
                domain_name=domain_name, property=json.dumps({'coverage': scope})))
        return {'result': 'ok'}
    except Exception as error:
        code = getattr(error, 'code', '')
        if not code and error.args and isinstance(error.args[0], dict):
            code = error.args[0].get('code', '')
        return {'result': 'error', 'message': 'domain_not_registration' if code in (
            'Domain.BeianInvalid', 'DomainNotRegistration') else 'domain_scope_update_failed'}


def desc_cdn(domain_name):
    client = create_client()
    result = client.describe_cdn_domain_detail(cdn_20180510_models.DescribeCdnDomainDetailRequest(domain_name = domain_name))
    show_result(result)
    return result

def stop_cdn(domain_name):
    client = create_client()
    result = client.stop_cdn_domain(cdn_20180510_models.StopCdnDomainRequest(domain_name = domain_name))
    show_result(result)
    return result

def start_cdn(domain_name):
    client = create_client()
    result = client.start_cdn_domain(cdn_20180510_models.StartCdnDomainRequest(domain_name = domain_name))
    show_result(result)
    return result

def desc_cdn_config(domain_name):
    client = create_client()
    result = client.describe_cdn_domain_configs(cdn_20180510_models.DescribeCdnDomainConfigsRequest(domain_name=domain_name))
    show_result(result)
    return result

def desc_cdn_cname(domain_name):
    client = create_client()
    result = client.describe_domain_cname(cdn_20180510_models.DescribeDomainCnameRequest(domain_name = domain_name))
    show_result(result)
    return result

def show_result(result):
    try:
        logging.info(json.dumps(result.to_map(),indent=2))
    except Exception as e:
        logging.exception("exception:", e)
        logging.info(result)

def verify_domain_owner(domain_name, verify_type='dnsCheck'):
    try:
        client = create_client()
        request = cdn_20180510_models.VerifyDomainOwnerRequest(domain_name=domain_name, verify_type=verify_type)
        result = client.verify_domain_owner_with_options(request, util_models.RuntimeOptions(connect_timeout=2000, read_timeout=4000))
        show_result(result)
        return not bool(result.body.content)
    except Exception as e:
        raise_provider_error(e)
        if error_code(e) in ('DomainOwnerVerifyFail', 'VerifyError'):
            return False
        logging.exception('Could not query CDN domain ownership')
        return None

def describe_domain_verify_data(domain_name):
    try:
        client = create_client()
        request = cdn_20180510_models.DescribeDomainVerifyDataRequest(domain_name=domain_name)
        result = client.describe_domain_verify_data_with_options(request, util_models.RuntimeOptions(connect_timeout=2000, read_timeout=4000))
        show_result(result)
        return {
            'result': 'ok',
            'data': {
                'verify_code': result.body.content['verifyCode'],
                'root_domain': result.body.content['RootDomain'],
                'verify_key': result.body.content['verifyKey']
            }
        }
    except Exception as e:
        raise_provider_error(e)
        logging.exception(e)
        return {
            'result': 'error',
            'message': 'failed_to_get_domain_verify_data'
        }

def describe_cdn_user_quota():
    client = create_client()
    result = client.describe_cdn_user_quota(cdn_20180510_models.DescribeCdnUserQuotaRequest())
    show_result(result)
    return result

def delete_cdn(domain_name):
    client = create_client()
    result = client.delete_cdn_domain(cdn_20180510_models.DeleteCdnDomainRequest(domain_name = domain_name))
    show_result(result)
    return result

def set_cdn_domain_config(domain_name, origin_host, sub_dir):
    client = create_client()
    functions = [
        {
            "functionArgs": [
                {"argName": "domain_name","argValue": origin_host}
            ],
            "functionName": "set_req_host_header"
        },
        {
            "functionArgs": [
                {"argName": "disable","argValue": "on"},
                {"argName": "keep_oss_args","argValue": "on"}
            ],
            "functionName": "set_hashkey_args"
        },
        {
            "functionArgs": [
                {"argName": "enable","argValue": "off"}
            ],
            "functionName": "range"
        },
        # {
        #     "functionArgs": [
        #         {"argName": "enable","argValue": "on"},
        #         {"argName": "scheme_origin","argValue": "https"},
        #         {"argName": "scheme_origin_port","argValue": "443"}
        #     ],
        #     "functionName": "forward_scheme"
        # },
        {
            "functionArgs": [
                {"argName": "enable","argValue": "on"},
                {"argName": "trim_js","argValue": "on"},
                {"argName": "trim_css","argValue": "on"}
            ],
            "functionName": "tesla"
        },
        {
            "functionArgs": [
                {"argName": "enable","argValue": "on"}
            ],
            "functionName": "gzip"
        },
        {
            "functionArgs": [
                {"argName": "path","argValue": "/"},
                {"argName": "ttl","argValue": "2592000"},
                {"argName": "weight","argValue": "99"}
            ],
            "functionName": "path_based_ttl_set"
        },
        {
            "functionArgs": [
                {"argName": "enable","argValue": "on"},
                {"argName": "name","argValue": "redirect_to_sub_site"},
                {"argName": "pos","argValue": "head"},
                {"argName": "pri","argValue": "0"},
                {"argName": "rule","argValue": "if match_re($uri, '^/\\.well-known/acme-challenge') {\n    rewrite(concat('https://connector.lanyingim.com',$uri), 'redirect')\n} else {\n    if eq($scheme, 'http') {\n        rewrite(concat('https://', $host, $uri), 'redirect', 301);\n    } else {\n        sub_dir = '/"+ sub_dir + "'\n        dst = concat(sub_dir, $uri)\n        rewrite(dst, 'break')\n    }\n}"},
                {"argName": "brk","argValue": "off"}
            ],
            "functionName": "edge_function"
        },
    ]
    functions_str = json.dumps(functions)
    result = client.batch_set_cdn_domain_config(cdn_20180510_models.BatchSetCdnDomainConfigRequest(domain_names=domain_name, functions=functions_str))
    show_result(result)
    return result

def set_cdn_domain_cert(domain_name, ssl_pem, ssl_key):
    client = create_client()
    req = cdn_20180510_models.SetCdnDomainSSLCertificateRequest(
        domain_name = domain_name,
        cert_type = 'upload',
        cert_name = 'auto_upload_'+str(int(time.time() * 1000)),
        sslprotocol = 'on',
        sslpub = ssl_pem,
        sslpri = ssl_key
    )
    result = client.set_cdn_domain_sslcertificate(req)
    show_result(result)
    return result

def set_cdn_http01_challenge_route(domain_name, challenge_origin_host='connector.lanyingim.com'):
    if has_cdn_http01_challenge_route(domain_name, challenge_origin_host):
        logging.info(f"set_cdn_http01_challenge_route skipped | domain_name:{domain_name}, reason:already_exists")
        return {
            'result': 'ok',
            'message': 'already_exists'
        }
    client = create_client()
    functions = [
        {
            "functionArgs": [
                {"argName": "enable", "argValue": "on"},
                {"argName": "name", "argValue": "redirect_http01_challenge"},
                {"argName": "pos", "argValue": "head"},
                {"argName": "pri", "argValue": "0"},
                {
                    "argName": "rule",
                    "argValue": "if match_re($uri, '^/\\.well-known/acme-challenge') {\n    rewrite(concat('https://" + challenge_origin_host + "',$uri), 'redirect')\n}"
                },
                {"argName": "brk", "argValue": "off"}
            ],
            "functionName": "edge_function"
        }
    ]
    functions_str = json.dumps(functions)
    req = cdn_20180510_models.BatchSetCdnDomainConfigRequest(
        domain_names=domain_name,
        functions=functions_str
    )
    result = client.batch_set_cdn_domain_config(req)
    show_result(result)
    return result

def has_cdn_http01_challenge_route(domain_name, challenge_origin_host='connector.lanyingim.com'):
    try:
        result = desc_cdn_config(domain_name)
        result_map = result.to_map() if hasattr(result, 'to_map') else {}
        serialized = json.dumps(result_map, ensure_ascii=False)
        return 'acme-challenge' in serialized and f"https://{challenge_origin_host}" in serialized
    except Exception as e:
        logging.exception(e)
        return False
