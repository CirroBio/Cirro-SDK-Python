"""
Back up a local folder to Cirro and keep it linked to its copy there (`cirro backup`).

POSIX only: the folder lock uses fcntl. Import this package only when a backup command
runs, so `import cirro` keeps working everywhere.
"""
