"""Untagged source documents: earnings exhibits, IR documents, and their store.

``source_documents`` records what each document is and where it came from;
its bytes live in a content-addressed blob store on disk (:mod:`.store`), so
the database never holds a machine path. EDGAR documents can be fetched again
on any machine; IR documents may vanish from the company's site, so the blob
store is their primary copy and is what ``make documents-backup`` copies.
"""
