import csv
import json
from pathlib import Path

import requests

from excluded_journals import load_excluded_source_ids

RESULTS_BASE_DIR = Path('search_results')
JOURNALS_FILE = 'journals.csv'
LLM_OUTPUTS_FILES = [RESULTS_BASE_DIR / 'llm_outputs.csv', RESULTS_BASE_DIR / 'llm_outputs_isr_studies.csv']
VERBOSE = True
FOLLOW_DOIS = False



def _parse_abstract_inverted_index(abstract_inverted_index):
    if not abstract_inverted_index:
        return ""

    word_positions = []
    for word, positions in abstract_inverted_index.items():
        for position in positions:
            word_positions.append((position, word))

    word_positions.sort(key=lambda x: x[0])
    abstract = " ".join([word for _, word in word_positions])
    if "An abstract is not available for this content" in abstract:
        return ""
    return abstract


def _follow_doi_redirects(doi):
    if not doi:
        return ""

    url = doi
    if not url.startswith('http'):
        url = f'https://doi.org/{doi.replace("https://doi.org/", "")}'

    try:
        response = requests.head(url, allow_redirects=True, timeout=(0.2, 0.2))
        return response.url
    except requests.exceptions.Timeout:
        if VERBOSE:
            print(f"Timeout following DOI {doi}, returning empty")
        return ""
    except Exception as e:
        print(f"Error following DOI {doi}: {e}")
        return e.args[0].pool.host if e.args else ""


def _check_pdf_exists(work_id):
    pdf_path = Path(f'pdfs/works/{work_id}.txt')
    return pdf_path.exists()


def _load_llm_work_ids():
    llm_work_ids = set()
    for llm_outputs_file in LLM_OUTPUTS_FILES:
        if not llm_outputs_file.exists():
            continue

        with open(llm_outputs_file, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            if 'id' not in reader.fieldnames:
                continue
            for row in reader:
                work_id = row.get('id', '')
                if work_id:
                    llm_work_ids.add(work_id)
    return llm_work_ids


def _load_existing_doi_follows(output_file):
    existing_follows = {}
    if Path(output_file).exists():
        with open(output_file, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            if 'doi_follow' in reader.fieldnames and 'id' in reader.fieldnames and 'doi' in reader.fieldnames:
                for row in reader:
                    work_id = row.get('id', '')
                    doi = row.get('doi', '')
                    doi_follow = row.get('doi_follow', '')
                    if work_id and doi_follow and doi_follow != doi:
                        existing_follows[work_id] = doi_follow
    return existing_follows


def _load_journal_mapping():
    journal_mapping = {}
    with open(JOURNALS_FILE, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            source_id = row['OpenAlexSourceId']
            journal_mapping[source_id] = row
    return journal_mapping


def _extract_data_from_json(json_data, journal_mapping, existing_doi_follows, llm_work_ids):
    results = []

    for i, item in enumerate(json_data):
        if VERBOSE:
            print(f"  Processing item {i + 1}/{len(json_data)}")
        row = {}

        openalex_prefix = 'https://openalex.org/'
        row['id'] = item.get('id', '').replace(openalex_prefix, '')
        row['doi'] = item.get('doi', '')
        if row['id'] in existing_doi_follows:
            row['doi_follow'] = existing_doi_follows[row['id']]
        else:
            row['doi_follow'] = _follow_doi_redirects(row['doi']) if FOLLOW_DOIS else ""
        row['has_pdf'] = _check_pdf_exists(row['id'])
        row['has_llm'] = row['id'] in llm_work_ids
        row['title'] = item.get('title', '')
        row['publication_date'] = item.get('publication_date', '')
        row['work_type'] = item.get('type', '')

        biblio = item.get('biblio') or {}
        first_page = biblio.get('first_page') or ''
        last_page = biblio.get('last_page') or ''
        row['pages'] = f'{first_page}-{last_page}' if first_page and last_page and first_page != last_page else first_page or last_page

        primary_location = item.get('primary_location', {})
        source = primary_location.get('source', {}) if primary_location else {}
        row['source_id'] = source.get('id', '').replace(openalex_prefix, '') if source else ''

        journal = journal_mapping.get(row['source_id'], {})
        row['journal_name'] = journal.get('Journal Name', '')
        row['journal_category'] = journal.get('Category', '')

        journal_url = journal.get('URL', '')
        row['jstor'] = 'jstor.org' in journal_url.lower()
        row['tandf'] = 'tandfonline.com' in journal_url.lower()

        open_access = item.get('open_access', {})
        row['oa_status'] = open_access.get('oa_status', '') if open_access else ''
        row['oa_url'] = open_access.get('oa_url', '') if open_access else ''

        authors = item.get('authorships', [])
        author_names = [author.get('raw_author_name') for author in authors if author.get('raw_author_name')]
        author_ids = [author.get('author', {}).get('id', '').replace(openalex_prefix, '') for author in authors if author.get('author', {}).get('id')]
        row['authors'] = ';'.join(author_names)
        row['author_ids'] = ';'.join(author_ids)

        row['cited_by_count'] = item.get('cited_by_count', 0)

        keywords = item.get('keywords', [])
        keyword_names = [kw.get('display_name', '') for kw in keywords if kw.get('display_name')]
        row['keywords'] = ';'.join(keyword_names)

        abstract_inverted_index = item.get('abstract_inverted_index')
        row['abstract'] = _parse_abstract_inverted_index(abstract_inverted_index)

        for category in row['journal_category'].split(';'):
            results.append({**row, 'journal_category': category})

    return results


def main():
    journal_mapping = _load_journal_mapping()
    excluded_source_ids = load_excluded_source_ids()
    llm_work_ids = _load_llm_work_ids()
    keyword_dirs = sorted([path for path in RESULTS_BASE_DIR.iterdir() if path.is_dir()])

    for results_dir in keyword_dirs:
        normalized_keyword = results_dir.name
        output_file = f"search_results/works_{normalized_keyword}.csv"
        all_data = []
        existing_doi_follows = _load_existing_doi_follows(output_file)

        json_files = list(results_dir.glob('*.json'))
        for i, json_file in enumerate(json_files):
            print(f"Processing {json_file.name} ({i + 1}/{len(json_files)})...")
            if json_file.name == "llm_outputs.json":
                continue
            if json_file.stem in excluded_source_ids:
                continue
            with open(json_file, 'r', encoding='utf-8') as f:
                json_data = json.load(f)
                data = _extract_data_from_json(json_data, journal_mapping, existing_doi_follows, llm_work_ids)
                all_data.extend(data)

        if all_data:
            fieldnames = all_data[0].keys()

            with open(output_file, 'w', newline='', encoding='utf-8') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames, quoting=csv.QUOTE_ALL)
                writer.writeheader()
                writer.writerows(all_data)

            print(f"Successfully created {output_file} with {len(all_data)} records")
        else:
            print(f"No data found to process for {normalized_keyword}")


if __name__ == "__main__":
    main()
