import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "tests"))
from personfolders import setUpModule, tearDownModule  # noqa: E402,F401 (per-user folders in a stand-in)


class ImportNameTest(unittest.TestCase):
    def test_alias_is_the_same_module(self):
        import abstraction.watch
        import abstraction_watch

        self.assertIs(abstraction_watch, abstraction.watch)
        for name in ("Closed", "Notice", "Subscription", "poll", "push", "settle"):
            self.assertIs(getattr(abstraction_watch, name), getattr(abstraction.watch, name))

    def test_protocol_portion_still_imports(self):
        import os, subprocess, sys
        from pathlib import Path

        here = Path(__file__).resolve().parent
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(here), str(here.parent / "py")]))
        code = "import abstraction.watch, abstraction.watch.api, abstraction_watch; assert abstraction_watch is abstraction.watch"
        subprocess.run([sys.executable, "-c", code], env=env, check=True, timeout=60)

if __name__ == "__main__":
    unittest.main()
