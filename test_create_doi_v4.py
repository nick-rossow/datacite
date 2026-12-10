import unittest

from create_DOI_v4 import build_creators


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


if __name__ == "__main__":
    unittest.main()
