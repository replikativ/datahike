package datahike.java;

import clojure.lang.Keyword;

/**
 * What a database does with an attribute that its schema does not declare.
 * Declared attributes are checked in both modes.
 *
 * @see <a href="https://github.com/replikativ/datahike/blob/main/doc/schema.md">Schema Documentation</a>
 */
public enum SchemaMode {
    /** Refuse to write it (default). */
    CLOSED("closed"),

    /** Install it on its first use, without a type. */
    OPEN("open");

    private final Keyword keyword;

    SchemaMode(String name) {
        this.keyword = Keyword.intern(name);
    }

    /**
     * Returns the Clojure keyword representation.
     *
     * @return the keyword for this mode
     */
    public Keyword toKeyword() {
        return keyword;
    }

    /**
     * Returns the string representation suitable for EDN/config maps.
     *
     * @return the string representation, ":closed" or ":open"
     */
    public String toEDNString() {
        return keyword.toString();
    }
}
