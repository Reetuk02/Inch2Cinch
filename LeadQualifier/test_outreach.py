"""Legacy starter-test filename retained; tests new batch outreach behavior."""
import unittest
from outreach import template_message

class TemplateTests(unittest.TestCase):
    def test_name_and_company(self):
        msg=template_message({'name':'Asha','company':'Northstar','normalized_source':'Referral'},
            {'product_name':'Sample Product','value_proposition':'A clear offering.','call_to_action':'Connect?','sender_name':'Team'})
        self.assertIn('Asha',msg)
        self.assertIn('Northstar',msg)
        self.assertIn('Sample Product',msg)
    def test_missing_names_do_not_invent_identity(self):
        msg=template_message({'name':'','company':'','normalized_source':'Referral'},
            {'product_name':'Sample Product','call_to_action':'Connect?','sender_name':'Team'})
        self.assertIn('Hello,',msg)
        self.assertNotIn('None',msg)

if __name__=='__main__': unittest.main()
