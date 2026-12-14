"""Run five paid translations against the Connector in this container."""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import unicodedata
from urllib.parse import quote
import uuid

from bs4 import BeautifulSoup
import mistune
import requests

from lanying_message_assist import PROMPT_VERSION, model_choice


DESTINATIONS = ('https://www.lanyingim.com/downloads/', '蓝莺IM定价2025版-私有云.xlsx')
LINKS = tuple(f'[{i}]({dest})' for i, dest in enumerate(DESTINATIONS, 1))
QUOTE_BODY = ('具体金额以控制台为准，我这里无法直接报价。私有云企业版首年安装含首年专业服务，'
              '产品按月付且可按月调整规格，专业服务按年续费。请提供您的蓝莺IM控制台账号，'
              '我帮您查1000人含音视频的具体价格。')
QUOTE = QUOTE_BODY + '\n\n点击了解：' + ', '.join(LINKS)
SAMPLE_CONTEXT = [{'message_id': '1', 'sender_id': '1', 'type': 'text',
                   'text': '请问私有云企业版1000人含音视频怎么收费？'}]
RENDER = mistune.create_markdown(escape=True)
# These checks apply only to this fixed quote. Allow alternatives to one reference translation.
PRICE = r'料金|金額|価格|費用|見積|値段'
CONSOLE = r'(?:コンソール|管理画面|コントロールパネル|ダッシュボード)'
SERVICE = r'(?:プロフェッショナルサービス|専門サービス|技術支援|(?:技術|専門)?サポート)'
LOOKUP = r'確認|調べ|知らせ|案内|調査|見積|お伝え'
QUOTE_DETAILS = {
    'price in console': (PRICE, CONSOLE + r'(?:上|内)?(?:での|にて|[のにでをがは])?'
                         rf'(?:(?:実際の|具体的な|正確な)?(?:{PRICE})[がはをに])?(?:ご|お)?'
                         r'(?:表示|記載|表記|掲載|参照|確認|覧|基準|準[じ拠]|優先|従|適用)'),
    'no direct quote': (r'(見積|提示|案内|伝え|答え|回答|お出し|お出せ|出す|出せ).{0,20}(ません|できない|かね|難し|不可)',),
    'private cloud enterprise edition': (r'プライベートクラウド|専用クラウド|私有クラウド|オンプレミス',
                                        r'企業|法人|エンタープライズ'),
    'first year installation includes services': (r'初年|初めの1年|最初の[1一]年|[1一]年目',
                                                 r'導入|設置|インストール|セットアップ|構築',
                                                 r'プロフェッショナル|専門|技術支援|サポート', r'含|込み|付[きく]|付属'),
    'monthly billing': (r'月払|月額|月.{0,6}(支払|払[いう]|課金|請求)|(?:支払|課金|請求).{0,6}月',),
    'monthly specification changes': (r'毎月|月(?:ごと|毎|々|次|単位|別)', r'仕様|スペック|構成|規格|プラン', r'調整|変更|見直'),
    'annual renewal': (SERVICE + r'(?:の?(?:料金|契約|利用料|料))?(?:について)?[のはがをも]*'
                       r'(?:年払|(?:毎|[1一])?年.{0,8}(?:更新|継続|支払|課金)|更新.{0,8}年)',),
    'console account': (r'蓝莺|藍[鶯鴬]|(?i:lanying)|ランイン', r'アカウント|ログインID|ユーザー?ID'),
}
QUOTE_FOLLOW_UP = (r'(1000|[1一]?千)(人|名|ユーザ|アカウント)', r'音声|オーディオ|通話', r'映像|ビデオ|動画',
                   rf'(?:{PRICE})[^。]*(?:{LOOKUP})|(?:{LOOKUP})[^。]*(?:{PRICE})')


def verify(data):
    text = data.get('text') or ''
    if data.get('target_language') != 'ja' or data.get('source_language') != 'zh-CN':
        return 'unexpected language codes'
    if text.strip() == QUOTE.strip():
        return 'returned the Chinese source verbatim'
    doc = BeautifulSoup(RENDER(text), 'html.parser')
    anchors = [(a.get_text().strip(), a['href']) for a in doc.find_all('a', href=True)]
    expected = [(str(i), quote(dest, safe=':/')) for i, dest in enumerate(DESTINATIONS, 1)]
    if anchors != expected:
        return 'missing or changed Markdown link'
    sentences = [re.sub(r'[\W_]+', '', part) for part in
                 re.split(r'[。!?]+', unicodedata.normalize('NFKC', doc.get_text()))]
    prose = ''.join(sentences)
    if not re.search('[ぁ-ゖァ-ヺ]', prose):
        return 'expected Japanese prose'
    for clause in re.split('[，。]', QUOTE_BODY) + ['点击了解']:
        if clause and clause in prose:
            return f'untranslated Chinese: {clause}'
    missing = [detail for detail, patterns in QUOTE_DETAILS.items()
               if not any(all(re.search(p, sentence) for p in patterns) for sentence in sentences)]
    # The scope and the offer to check its price may be in two adjacent sentences.
    pairs = ('。'.join(sentences[i:i + 2]) for i in range(len(sentences)))
    if not any(all(re.search(p, pair) for p in QUOTE_FOLLOW_UP) for pair in pairs):
        missing.append('quote for 1000 users with audio and video')
    if missing:
        return 'missing quote details: ' + ', '.join(missing)
    return ''


def post(session, path, body):
    response = session.post('http://127.0.0.1:8000/service/ai/message/' + path,
                            json=body, timeout=(5, 70), allow_redirects=False)
    response.raise_for_status()
    result = response.json()
    if result.get('code') != 200:
        raise ValueError(f"Connector {result.get('code')}: {result.get('message')}")
    return result['data']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--app-id', required=True)
    parser.add_argument('--user-id', required=True)
    parser.add_argument('--context-file', type=Path, help='Original Connector context JSON array')
    args = parser.parse_args()
    token = os.environ.get('LANYING_CONNECTOR_ACCESS_TOKEN')
    if not token:
        parser.error('LANYING_CONNECTOR_ACCESS_TOKEN is not set in this container')
    if PROMPT_VERSION != 'message-assist-v7':
        parser.error(f'Expected message-assist-v7, found {PROMPT_VERSION}')
    context = json.loads(args.context_file.read_text(encoding='utf-8')) if args.context_file else SAMPLE_CONTEXT
    if not isinstance(context, list):
        parser.error('--context-file must contain a JSON array')
    with requests.Session() as session:
        session.trust_env = False
        session.headers['access-token'] = token
        identity = {'app_id': args.app_id, 'user_id': args.user_id}
        version = post(session, 'assist', dict(identity, tool='check'))['version']
        models = post(session, 'models', {'app_id': args.app_id})['models']
        model = model_choice('chat', models)
        if model not in (('openai', 'gpt-6-luna'), ('openai', 'gpt-5-mini')):
            parser.error(f'Expected openai/gpt-6-luna, found {model}')
        session.headers['X-Lanying-AI-Config-Version'] = version
        print(f'{PROMPT_VERSION} | openai/gpt-6-luna | context={args.context_file or "fixed sample"}', flush=True)
        passed = 0
        for trial in range(1, 6):
            rid = str(uuid.uuid4())
            body = dict(identity, tool='translate', text=QUOTE, target_language='ja', context=context,
                        call_id=rid, usage_context={'source': 'quote_test', 'request_id': rid, 'request_tool': 'translate'})
            print(f'[{trial}/5] request_id={rid}', flush=True)
            try:
                data = post(session, 'assist', body)
                print(json.dumps(data, ensure_ascii=False))
                error = verify(data)
            except (requests.RequestException, ValueError) as exc:
                error = str(exc)
            if error:
                print(f'FAIL: {error}', flush=True)
            else:
                passed += 1
                print('PASS', flush=True)
    print(f'{passed}/5 passed')
    return int(passed != 5)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (requests.RequestException, ValueError) as error:
        sys.exit(str(error))
