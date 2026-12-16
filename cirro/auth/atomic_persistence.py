import os
import tempfile

from msal_extensions import FilePersistence


class AtomicFilePersistence(FilePersistence):
    """
    Replaces the file in one step. FilePersistence empties it before writing, and another
    process reading at that moment would treat the saved login as invalid and delete it.
    """
    def save(self, content):
        # mkstemp makes the file readable only by its owner
        fd, temp_path = tempfile.mkstemp(dir=os.path.dirname(self._location), prefix='.token-')
        with os.fdopen(fd, 'w') as handle:
            handle.write(content)
        os.replace(temp_path, self._location)
