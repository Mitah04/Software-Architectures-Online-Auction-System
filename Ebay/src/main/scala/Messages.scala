import akka.actor.typed.ActorRef

// Base trait for all messages
sealed trait EBayMessage

// Events
sealed trait Event extends EBayMessage

case class AuctionCreated(
                           auctionId: String,
                           seller: ActorRef[SellerMessage],
                           item: String,
                           price: Double
                         ) extends Event
                         
case class AuctionCancelled(
                             auction: AuctionState,
                             seller: ActorRef[SellerMessage]
                         ) extends Event
                         
case class AuctionRetrieved(
                             auction: Option[AuctionState],
                             replyTo: ActorRef[BidderMessage]
                           ) extends Event

case class AuctionListRetrieved(
                                 auctions: List[AuctionState],
                                 replyTo: ActorRef[BidderMessage]
                               ) extends Event

case class BidPlaced(
                      auction: AuctionState,
                      price: Double,
                      bidder: ActorRef[BidderMessage]
                    ) extends Event

case class BidWithdrawn(
                         auction: AuctionState,
                         bid: Bid
                       ) extends Event

case class AuctionUpdated(
                           auction: AuctionState
                         ) extends Event

case class AuctionEnded(
                         auction: AuctionState
                       ) extends Event

// Commands
sealed trait Command extends EBayMessage

case class CreateAuction(
                          seller: ActorRef[SellerMessage],
                          item: String,
                          price: Double,
                          ebay: ActorRef[Command]
                        ) extends Command
case class GetAuctions(
                        replyTo: ActorRef[BidderMessage]
                      ) extends Command

case class CancelAuction(
                          seller: ActorRef[SellerMessage],
                          auction: AuctionState
                        ) extends Command

case class GetAuctionsList(
                            replyTo: ActorRef[BidderMessage]
                          ) extends Command

case class PlaceBid(
                     auction: AuctionState,
                     price: Double,
                     bidder: BidderState
                   ) extends Command

case class WithdrawBid(
                        auction: AuctionState,
                        bidder: ActorRef[BidderMessage],
                        ebay: ActorRef[Command]
                      ) extends Command

case class UpdateAuction(
                          auction: AuctionState
                        ) extends Command
                        
case class EndAuction(
                       auction: AuctionState
                     ) extends Command



// Seller messages
sealed trait SellerMessage extends EBayMessage

case class CreateAuctionRequest(
                                 item: String,
                                 price: Double,
                                 ebay: ActorRef[Command]
                               ) extends SellerMessage
                               
case class CancelAucitonRequest(
                                 index: Int,
                                 ebay: ActorRef[Command]
                               ) extends SellerMessage
                               
case class AuctionCreationResponse(
                                    auction: AuctionState
                                  ) extends SellerMessage
case class AuctionCancellationResponse(
                                       auction: AuctionState
                                     ) extends SellerMessage

case class AuctionSuccessNotificationSeller(
                                            auction: AuctionState
                                          ) extends SellerMessage


// Bidder messages
sealed trait BidderMessage extends EBayMessage

case class GetAuctionsRequest(
                               bidder: ActorRef[BidderMessage], 
                               ebay: ActorRef[Command]
                             ) extends BidderMessage
                             
case class AuctionRetrievalResponse(
                                     auction: Option[AuctionState]
                                   ) extends BidderMessage
                                   
case class GetAuctionsListRequest(
                                   bidder: ActorRef[BidderMessage], 
                                   ebay: ActorRef[Command]
                                 ) extends BidderMessage
                                 
case class AuctionListRetrievalResponse(
                                         auctions: List[AuctionState]
                                       ) extends BidderMessage
                                       
case class PlaceBidRequest( 
                            price: Double, 
                            ebay: ActorRef[Command]
                          ) extends BidderMessage
                          
case class BidPlacedResponse(
                              auction: Option[AuctionState], 
                              price: Double
                            ) extends BidderMessage
                            
case class WithdrawBidRequest(
                               index: Int, ebay: ActorRef[Command]
                             ) extends BidderMessage
                             
case class BidWithdrawnResponse() extends BidderMessage

case class BidPlacedNotification(
                                  auction: AuctionState, 
                                  name: String, 
                                  price: Double
                                ) extends BidderMessage
                                
case class AuctionSuccessNotificationBidder(
                                             auction: AuctionState
                                           ) extends BidderMessage


sealed trait BankMessage extends EBayMessage

case class RegisterAccount(
                            accountId: Int
                          ) extends BankMessage
                          
case class NotifyAuctionSuccess(
                                 bidder: ActorRef[BidderMessage], 
                                 seller: ActorRef[SellerMessage], 
                                 auciton: AuctionState
                               ) extends BankMessage

case object TerminateSystem extends EBayMessage