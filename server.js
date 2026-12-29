// Règle LexiCartes : au moins 1 carte de la main du joueur doit être utilisée dans PLAY_WORD
function handlePlayWord(room, player, msg) {
  const cardIds = Array.isArray(msg.cardIds) ? msg.cardIds : [];
  const handIds = new Set((player.hand || []).map((c) => c.id));
  const usedFromHand = cardIds.filter((id) => handIds.has(id));
  if (usedFromHand.length < 1) {
    return sendActionRejected(player, 'Vous devez utiliser au moins une carte de votre main.');
  }
  // ... suite du traitement PLAY_WORD existant ...
}
