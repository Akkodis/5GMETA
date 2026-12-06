from keycloak import KeycloakAuthenticationError
from  py5gmeta.common import identity
import unittest
import envconfig

class Identity:
    def __init__(self):
        self.username = ""
        self.password = ""
        self.client_id = ""
        self.client_secrert = ""
        self.url = ""
        self.realm = ""

@envconfig.requires_platform_credentials
class IdentityTestCase(unittest.TestCase):
    def setUp(self):
        self.genuine_username = envconfig.USERNAME
        self.genuine_user_password = envconfig.PASSWORD
        self.rogue_user_name = "Alice"
        self.roque_user_password = "invalid-password"
        self.realm_name = envconfig.REALM_NAME
        self.client_id = envconfig.CLIENT_ID
        self.client_secret = envconfig.CLIENT_SECRET
        self.identity_url = envconfig.IDENTITY_URL


    def test_genuine_user_authentication(self):
        auth_headers = identity.get_header_with_token(self.identity_url, self.realm_name, self.client_id,
                                                           self.client_secret, self.genuine_username, self.genuine_user_password)
        self.assertIn('Authorization', auth_headers)

    def test_rogue_user_authentication(self):
        self.assertRaises(KeycloakAuthenticationError, identity.get_header_with_token(self.identity_url, self.realm_name, self.client_id,
                                                           self.client_secret, self.rogue_user_name, self.roque_user_password) )