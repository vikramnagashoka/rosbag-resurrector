import { createContext, useContext } from 'react'

// Which file a page's bag is (`bagState`): another one once it was written
// again, moved, or scanned. Everything read from the bag has it among its
// deps, so an open page reads the new file where it stands. Making the page
// anew would lose the note being typed, the open dialogs and the place.
export const BagFile = createContext('')
export const useBagFile = () => useContext(BagFile)
