# golgg_crawl.py
# -*- coding: utf-8 -*-
"""
GOL.GG 크롤러 (LPL/LEC/LCK/LTA North/LTA South/LCP)
- Match list / Picks & Bans / Ranking 수집
- 정규화 스키마로 파싱하여 Parquet 저장
"""

import re
import time
import argparse
import pathlib
from typing import Dict, List, Tuple
import requests
import pandas as pd
from bs4 import BeautifulSoup
from urllib.parse import quote
from datetime import datetime
import pytz

BASE = "https://gol.gg/tournament"
HDRS = {
    "User-Agent": "Mozilla/5.0 (compatible; LoL-Worlds-Predictor/1.0; +https://example.org)",
    "Accept-Language": "en;q=0.9,ko;q=0.8",
}

# ====== 1) 대상 토너먼트 목록 ======
# ※ 아래 값들은 '페이지 타이틀과 동일한 문자열'이어야 함.
#    (필요 시 추가/수정하세요)
TOURNAMENTS: Dict[str, Dict[str, List[str]]] = {
    "LPL": {
        "2025": [
            "LPL 2025 Split 1",
            "LPL 2025 Split 2",
            "LPL 2025 Split 2 Playoffs",
            "LPL 2025 Split 2 Placements",
            "LPL 2025 Split 3",
            "LPL 2025 Regional Finals",
            "LPL 2025 Grand Finals",
        ]
    },
    "LEC": {
        "2025": [
            "LEC Winter 2025",
            "LEC 2025 Winter Playoffs",
            "LEC 2025 Spring Season",
            "LEC 2025 Spring Playoffs",
            "LEC 2025 Summer Season",
            "LEC 2025 Summer Playoffs",
        ]
    },
    "LCK": {
        "2025": [
            "LCK 2025 Rounds 1-2",   # 필요 시 시즌/플옵 등 추가
        ]
    },
    "LTA NORTH": {
        "2025": [
            "LTA North 2025 Split 1",
            "LTA North 2025 Split 2",
            "LTA North 2025 Split 3",
        ]
    },
    "LTA SOUTH": {
        "2025": [
            "LTA South 2025 Split 1",
            "LTA South 2025 Split 2",
            "LTA South 2025 Split 3",
        ]
    },
    "LCP": {
        "2025": [
            "LCP 2025 Season Kickoff",
            "LCP 2025 Season Kickoff Qualifying Series",
            "LCP 2025 Mid Season",
            "LCP 2025 Mid Season Qualifying Series",
            "LCP 2025 Season Finals",
            "LCP 2025 Season Finals Playoffs",
        ]
    },
}

# ====== 2) 유틸 ======
KST = pytz.timezone("Asia/Seoul")

def safe_get(url: str, sleep: float = 1.5, retries: int = 3) -> str:
    """Rate-limit & retry 포함 GET"""
    last_exc = None
    for _ in range(retries):
        try:
            resp = requests.get(url, headers=HDRS, timeout=20)
            if resp.status_code == 200:
                time.sleep(sleep)
                return resp.text
            else:
                last_exc = RuntimeError(f"HTTP {resp.status_code} for {url}")
        except Exception as e:
            last_exc = e
        time.sleep(1.0 + sleep)
    raise last_exc

def to_kst_date(s: str) -> str:
    """YYYY-MM-DD(사이트 표기) → KST ISO date로 통일 (그대로면 그대로 반환)"""
    s = s.strip()
    # gol.gg는 보통 'YYYY-MM-DD' 문자열을 제공
    try:
        dt = datetime.strptime(s, "%Y-%m-%d")
        # 날짜만 있을 때는 naive → KST 로컬 데이트로 취급
        return dt.strftime("%Y-%m-%d")
    except Exception:
        return s

def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")

def make_match_id(tournament: str, date_str: str, team_blue: str, team_red: str, game_no: str) -> str:
    return f"{slug(tournament)}_{date_str}_{slug(team_blue)}_vs_{slug(team_red)}_g{game_no or '1'}"

def norm_team_name(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip()

def text_or_none(el) -> str:
    return el.get_text(strip=True) if el else ""

def pick_table_rows(soup: BeautifulSoup) -> List[List[str]]:
    """table → rows(text) (thead 인식, tbody 인식 둘 다 커버)"""
    tables = soup.select("table")
    for tb in tables:
        trs = tb.select("tr")
        rows = []
        for tr in trs:
            tds = [td.get_text(" ", strip=True) for td in tr.select("th, td")]
            # 빈행/머리글만인 경우 스킵은 파서에서 처리
            rows.append(tds)
        if len(rows) > 1 and any("Date" in " ".join(r) or "Patch" in " ".join(r) for r in rows[:2]):
            return rows
    # fallback: 첫 테이블
    if tables:
        trs = tables[0].select("tr")
        return [[td.get_text(" ", strip=True) for td in tr.select("th, td")] for tr in trs]
    return []

# ====== 3) 파서: Match list ======
def parse_match_list(tournament: str) -> pd.DataFrame:
    url = f"{BASE}/tournament-matchlist/{quote(tournament)}/"
    html = safe_get(url)
    soup = BeautifulSoup(html, "lxml")
    rows = pick_table_rows(soup)

    if not rows:
        return pd.DataFrame(columns=[
            "tournament","date","stage","patch","team_blue","team_red","winner","game_no","match_id"
        ])

    header = [h.lower() for h in rows[0]]
    data_rows = rows[1:]

    # 컬럼 인덱스 유추(방어형)
    def idx(*keys):
        for k in keys:
            for i, h in enumerate(header):
                if k in h:
                    return i
        return None

    i_teams = idx("teams")
    i_result = idx("result", "score")
    i_stage  = idx("round", "stage")
    i_patch  = idx("patch")
    i_date   = idx("date")

    out = []
    for r in data_rows:
        if len(r) < 3:  # 빈 행
            continue
        teams_txt = r[i_teams] if i_teams is not None and i_teams < len(r) else ""
        # 예: "T1 vs G2 Esports" 형태
        m = re.split(r"\s+vs\s+", teams_txt, flags=re.I)
        team_blue, team_red = (m[0], m[1]) if len(m) == 2 else ("", "")
        team_blue = norm_team_name(team_blue)
        team_red  = norm_team_name(team_red)

        result_txt = r[i_result] if i_result is not None and i_result < len(r) else ""
        # 예: "T1 1 - 0 G2 Esports" 혹은 우측 승자 강조 → 단순화
        winner = None
        if " - " in result_txt:
            # 스코어만 있는 경우(예: "1 - 0")
            score = result_txt.strip()
            # 승자 유추는 어려우므로 match list에서 종종 bold/링크로 구분 → 보정 로직
            # soup를 더 타고 들어가면 승자 링크가 있는데, 여기선 간단화: 스코어만 저장
        # 승자 텍스트를 th/td 링크 굵기에서 뽑을 수도 있으나, 일단 None → 후속 정제 권장
        # (예측용으론 target을 팀시점으로 만들 것이므로 여기선 winner가 없어도 OK)

        stage = r[i_stage] if i_stage is not None and i_stage < len(r) else ""
        patch = r[i_patch] if i_patch is not None and i_patch < len(r) else ""
        date  = r[i_date] if i_date is not None and i_date < len(r) else ""
        date  = to_kst_date(date)

        # BoX 내 game 번호는 별도 표기가 없을 수 있어 1로 디폴트
        game_no = "1"
        match_id = make_match_id(tournament, date, team_blue, team_red, game_no)

        out.append({
            "tournament": tournament,
            "date": date,
            "stage": stage,
            "patch": patch,
            "team_blue": team_blue,
            "team_red": team_red,
            "winner": winner,  # 후처리/정교화 권장
            "game_no": game_no,
            "match_id": match_id
        })

    return pd.DataFrame(out)

# ====== 4) 파서: Picks & Bans ======
def parse_picks_bans(tournament: str) -> pd.DataFrame:
    url = f"{BASE}/tournament-picksandbans/{quote(tournament)}/"
    html = safe_get(url)
    soup = BeautifulSoup(html, "lxml")

    # 이 페이지는 보통 'All champions' 요약 외에 경기별 드래프트 테이블/링크가 제공됨.
    # 간단 버전: 경기별 행이 있는 테이블 탐색 → (가능하면) Blue/Red 픽밴 추출
    # 사이트 변경에 취약하므로 우선 최소 공통 스키마만 저장
    rows = pick_table_rows(soup)
    if not rows:
        return pd.DataFrame(columns=[
            "tournament","match_id","blue_bans","red_bans","blue_picks","red_picks"
        ])

    header = [h.lower() for h in rows[0]]
    data_rows = rows[1:]

    # 가능한 헤더명 후보
    idx_match = next((i for i,h in enumerate(header) if "match" in h or "game" in h or "teams" in h), None)
    idx_blueb = next((i for i,h in enumerate(header) if "blue ban" in h or "blue bans" in h), None)
    idx_redb  = next((i for i,h in enumerate(header) if "red ban" in h or "red bans" in h), None)
    idx_bluep = next((i for i,h in enumerate(header) if "blue pick" in h or "blue picks" in h), None)
    idx_redp  = next((i for i,h in enumerate(header) if "red pick" in h or "red picks" in h), None)

    out = []
    for r in data_rows:
        if len(r) <= 2: 
            continue
        match_txt = r[idx_match] if idx_match is not None and idx_match < len(r) else ""
        # match_txt에서 팀/날짜를 추정해 match_id 구성(간단화)
        # 실제 운영에선 match list 조인(teams+date)으로 정확히 매칭 권장
        blue_bans = r[idx_blueb] if idx_blueb is not None and idx_blueb < len(r) else ""
        red_bans  = r[idx_redb]  if idx_redb is not None and idx_redb  < len(r) else ""
        blue_pks  = r[idx_bluep] if idx_bluep is not None and idx_bluep < len(r) else ""
        red_pks   = r[idx_redp]  if idx_redp is not None and idx_redp  < len(r) else ""

        # 임시 match_id (정확 매핑은 match list와 조인 시 보정)
        match_id = slug(tournament) + "_" + slug(match_txt) if match_txt else None

        out.append({
            "tournament": tournament,
            "match_id": match_id,
            "blue_bans": blue_bans,
            "red_bans": red_bans,
            "blue_picks": blue_pks,
            "red_picks": red_pks,
        })

    return pd.DataFrame(out)

# ====== 5) 파서: Ranking(팀 순위/성적) ======
def parse_ranking(tournament: str) -> pd.DataFrame:
    url = f"{BASE}/tournament-ranking/{quote(tournament)}/"
    html = safe_get(url)
    soup = BeautifulSoup(html, "lxml")
    rows = pick_table_rows(soup)
    if not rows:
        return pd.DataFrame(columns=[
            "tournament","team","winrate","wins","losses","gameduration","gdm"
        ])

    header = [h.lower() for h in rows[0]]
    data_rows = rows[1:]

    # 헤더 유추
    def find_idx(name_options: List[str]):
        for i, h in enumerate(header):
            for name in name_options:
                if name in h:
                    return i
        return None

    i_team  = find_idx(["team"])
    i_wr    = find_idx(["win rate", "winrate"])
    i_wins  = find_idx(["wins"])
    i_loss  = find_idx(["losses"])
    i_gdur  = find_idx(["game duration"])
    i_gdm   = find_idx(["gdm", "gold diff"])

    out = []
    for r in data_rows:
        if len(r) < 2:
            continue
        out.append({
            "tournament": tournament,
            "team": r[i_team] if i_team is not None and i_team < len(r) else "",
            "winrate": r[i_wr] if i_wr is not None and i_wr < len(r) else "",
            "wins": r[i_wins] if i_wins is not None and i_wins < len(r) else "",
            "losses": r[i_loss] if i_loss is not None and i_loss < len(r) else "",
            "gameduration": r[i_gdur] if i_gdur is not None and i_gdur < len(r) else "",
            "gdm": r[i_gdm] if i_gdm is not None and i_gdm < len(r) else "",
        })

    return pd.DataFrame(out)

# ====== 6) 실행 파이프라인 ======
def crawl_all(out_dir: pathlib.Path) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    out_dir.mkdir(parents=True, exist_ok=True)
    all_matches, all_drafts, all_rank = [], [], []

    for league, years in TOURNAMENTS.items():
        for year, tour_list in years.items():
            for t in tour_list:
                print(f"[{league}][{year}] {t}")
                try:
                    df_m = parse_match_list(t)
                    if not df_m.empty:
                        df_m["league"] = league
                        df_m["year"] = year
                        all_matches.append(df_m)
                except Exception as e:
                    print(f"  ! match list fail: {t} -> {e}")

                try:
                    df_d = parse_picks_bans(t)
                    if not df_d.empty:
                        df_d["league"] = league
                        df_d["year"] = year
                        all_drafts.append(df_d)
                except Exception as e:
                    print(f"  ! picks&bans fail: {t} -> {e}")

                try:
                    df_r = parse_ranking(t)
                    if not df_r.empty:
                        df_r["league"] = league
                        df_r["year"] = year
                        all_rank.append(df_r)
                except Exception as e:
                    print(f"  ! ranking fail: {t} -> {e}")

    df_matches = pd.concat(all_matches, ignore_index=True) if all_matches else pd.DataFrame()
    df_drafts  = pd.concat(all_drafts, ignore_index=True)  if all_drafts  else pd.DataFrame()
    df_rank    = pd.concat(all_rank, ignore_index=True)    if all_rank    else pd.DataFrame()

    # 저장
    if not df_matches.empty:
        df_matches.to_parquet(out_dir / "matches.parquet", index=False)
    if not df_drafts.empty:
        df_drafts.to_parquet(out_dir / "drafts.parquet", index=False)
    if not df_rank.empty:
        df_rank.to_parquet(out_dir / "ranking.parquet", index=False)

    return df_matches, df_drafts, df_rank

# ====== 7) CLI ======
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=str, default="./data/parquet", help="출력 폴더")
    args = ap.parse_args()
    out_dir = pathlib.Path(args.out)
    crawl_all(out_dir)
