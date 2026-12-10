import unittest

import math

from create_DOI_v5 import (
    append_suffix_to_url,
    build_contributors,
    build_creators,
    publish_doi,
)


class BuildCreatorsTests(unittest.TestCase):
    def test_builds_multiple_creators_from_numbered_columns(self):
        creators = build_creators({
            "funder 1": "First Organisation",
            "funder 1 ror": "01abcde12",
            "funder 2": "Second Organisation",
            "funder 2 ror": "https://ror.org/02abcde34",
        })

        self.assertEqual(creators, [
            {
                "name": "First Organisation",
                "nameType": "Organizational",
                "affiliation": [{
                    "affiliationIdentifier": "https://ror.org/01abcde12",
                    "affiliationIdentifierScheme": "ROR",
                }],
            },
            {
                "name": "Second Organisation",
                "nameType": "Organizational",
                "affiliation": [{
                    "affiliationIdentifier": "https://ror.org/02abcde34",
                    "affiliationIdentifierScheme": "ROR",
                }],
            },
        ])

    def test_falls_back_to_phenomics_australia(self):
        creators = build_creators({"funder 1": ""})

        self.assertEqual(creators[0]["name"], "Phenomics Australia")
        self.assertEqual(
            creators[0]["affiliation"][0]["affiliationIdentifier"],
            "https://ror.org/0201hm243",
        )

    def test_builds_researcher_and_producers(self):
        contributors = build_contributors({
            "first name": "Ada",
            "last name": "Lovelace",
            "orcid": "0000-0001-2345-6789",
            "producer 1": "First Producer",
            "producer 1 ror": "01abcde12",
            "producer 2": "Second Producer",
        })

        self.assertEqual(contributors[0]["name"], "Lovelace, Ada")
        self.assertEqual(
            contributors[0]["nameIdentifiers"][0]["nameIdentifier"],
            "https://orcid.org/0000-0001-2345-6789",
        )
        self.assertEqual(contributors[1]["name"], "First Producer")
        self.assertEqual(contributors[2]["name"], "Second Producer")

    def test_appends_suffix_to_existing_query_string(self):
        url = append_suffix_to_url(
            "https://example.org/project?view=all",
            "?wdt_column_filter[5]=10.1234/example",
        )

        self.assertEqual(
            url,
            "https://example.org/project?view=all&wdt_column_filter[5]=10.1234/example",
        )

    def test_missing_names_are_skipped_with_a_result_tuple(self):
        result = publish_doi(
            {
                "project title": "Test project",
                "first name": math.nan,
                "last name": "",
                "doi": "10.1234/example",
            },
            dry_run=True,
            api_url="https://example.org/dois",
            username="repository",
            password="password",
            append_suffix_flag=False,
            prefix=None,
            event="draft",
            publication_year=2026,
        )

        self.assertEqual(result, (None, None))


if __name__ == "__main__":
    unittest.main()
