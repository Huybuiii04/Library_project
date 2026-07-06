"""Legacy entrypoint kept for compatibility.

Use bronze_layer.py, silver_layer.py, and gold_layer.py. The old monolithic
script used different bucket names and schema conventions.
"""

from bronze_layer import main


if __name__ == "__main__":
    main()
